#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import json
import boto3
import logging
import os
import time
import uuid
from datetime import datetime
from botocore.exceptions import ClientError

# =========================
# Configuração de logs
# =========================
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# DLQ
DLQ_URL = os.getenv("DLQ_URL", "https://sqs.us-east-1.amazonaws.com/123456789012/iabs-tools-dlq")
sqs_client = boto3.client("sqs")

# Bedrock clients
bedrock_client = boto3.client("bedrock-runtime")
bedrock_agent_client = boto3.client("bedrock-agent-runtime")

# SageMaker client (para Bertimbau LLM se configurado)
sagemaker_client = boto3.client("sagemaker-runtime")
BERTIMBAU_ENDPOINT = os.getenv("BERTIMBAU_ENDPOINT", None)

# Knowledge Base ID (Corpus Jurídico Inteligente)
KB_ID = os.getenv("BEDROCK_KB_CORPUS_ID", "kb-corpus-juridico")

# =========================
# Ingestão de resultados
# =========================
def ingest_tool_output(tool_name, document_id, text, metadata):
    logger.info(f"[{tool_name}] Ingestão do resultado para DocumentID={document_id}")
    return {
        "tool_name": tool_name,
        "document_id": document_id,
        "text": text,
        "metadata": metadata,
        "status": "success"
    }

# =========================
# Montagem da query RAG contextual
# =========================
def prepare_rag_query(query, process_type, subtype, metadata):
    context_info = f"Contexto: {process_type} - {subtype}\nMetadados: {json.dumps(metadata)}"
    enriched_query = f"{context_info}\n\nPergunta: {query}"
    return enriched_query

# =========================
# Consulta ao Corpus Jurídico via KB
# =========================
def query_corpus_kb(query_text: str, top_k: int = 5):
    try:
        response = bedrock_agent_client.retrieve(
            knowledgeBaseId=KB_ID,
            retrievalQuery={"text": query_text},
            retrievalConfiguration={"vectorSearchConfiguration": {"numberOfResults": top_k}}
        )
        results = [doc["content"]["text"] for doc in response.get("retrievalResults", [])]
        logger.info(f"[KB] Resultados encontrados: {len(results)}")
        return results
    except Exception as e:
        logger.error(f"[KB] Erro ao consultar Corpus Jurídico Inteligente: {e}")
        return []

# =========================
# Chamada ao Bedrock (Claude/Titan)
# =========================
def call_bedrock_rag(query: str, model_id: str = "anthropic.claude-v3", retries: int = 3, backoff: int = 2):
    attempt = 0
    while attempt < retries:
        try:
            response = bedrock_client.invoke_model(
                modelId=model_id,
                body=json.dumps({"prompt": query, "max_tokens": 500}),
                contentType="application/json"
            )
            result = json.loads(response["body"].read())
            return result.get("outputText", None)
        except Exception as e:
            logger.error(f"[Bedrock] Erro (tentativa {attempt+1}): {e}")
            attempt += 1
            time.sleep(backoff ** attempt)
    return None

# =========================
# Chamada ao Bertimbau (SageMaker)
# =========================
def call_bertimbau(query: str):
    if not BERTIMBAU_ENDPOINT:
        logger.warning("[BERTimbau] Endpoint não configurado, ignorando chamada.")
        return None
    try:
        response = sagemaker_client.invoke_endpoint(
            EndpointName=BERTIMBAU_ENDPOINT,
            ContentType="application/json",
            Body=json.dumps({"text": query})
        )
        result = json.loads(response["Body"].read())
        return result.get("generated_text", None)
    except Exception as e:
        logger.error(f"[BERTimbau] Falha ao chamar endpoint: {e}")
        return None

# =========================
# Envio para DLQ
# =========================
def send_to_dlq(event, error_message):
    try:
        payload = {"original_event": event, "error": error_message}
        sqs_client.send_message(QueueUrl=DLQ_URL, MessageBody=json.dumps(payload))
        logger.info("Evento enviado para DLQ com sucesso")
    except Exception as e:
        logger.error(f"Falha ao enviar para DLQ: {e}")

# =========================
# Handler principal
# =========================
def lambda_handler(event, context):
    logger.info(f"Evento recebido: {json.dumps(event)}")

    try:
        # ===== Entrada =====
        case_id = event.get("CaseID", str(uuid.uuid4()))
        tenant_id = event.get("TenantID", "unknown")
        user_id = event.get("UserID", None)
        document_id = event.get("DocumentID", "rag_000")
        query = event.get("query", "Consulta não definida")
        metadata = event.get("Metadata", {})

        process_type = event.get("ProcessType", "Outro")
        subtype = event.get("SubType", "Outro Documento")

        # Auditoria
        correlation_id = str(uuid.uuid4())
        timestamp = datetime.utcnow().isoformat()

        # ===== Consulta Corpus Jurídico Inteligente =====
        enriched_query = prepare_rag_query(query, process_type, subtype, metadata)
        corpus_results = query_corpus_kb(enriched_query)

        # ===== Modelo generativo (Bedrock ou BERTimbau) =====
        response_text = None

        # 1) Se Corpus trouxe resultados, usamos como contexto
        if corpus_results:
            contexto = "\n".join(corpus_results)
            enriched_query = f"{enriched_query}\n\nContexto Jurídico:\n{contexto}"

        # 2) Bedrock (Claude/Titan)
        response_text = call_bedrock_rag(enriched_query)

        # 3) Se falhar, tenta Bertimbau
        if not response_text:
            response_text = call_bertimbau(enriched_query)

        # 4) Se ainda falhar, fallback
        if not response_text:
            response_text = f"[Fallback] Resposta simulada para: {enriched_query[:120]}..."

        # ===== Saída =====
        output = {
            "status": "SUCCESS",
            "CaseID": case_id,
            "TenantID": tenant_id,
            "UserID": user_id,
            "ProcessType": process_type,
            "SubType": subtype,
            "DocumentID": document_id,
            "CorrelationID": correlation_id,
            "Timestamp": timestamp,
            "CorpusMatches": corpus_results,
            "RAG_Response": response_text
        }

        logger.info(f"Saída final: {json.dumps(output)}")
        return output

    except Exception as e:
        error_message = str(e)
        logger.error(f"Erro crítico no processamento: {error_message}")
        send_to_dlq(event, error_message)
        return {
            "status": "FAILED",
            "error": error_message,
            "CorrelationID": str(uuid.uuid4()),
            "Timestamp": datetime.utcnow().isoformat()
        }
# ========================= =========================   