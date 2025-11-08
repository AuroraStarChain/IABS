#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import json
import boto3
import os
import logging
import uuid
from datetime import datetime
from botocore.exceptions import ClientError

# =========================
# Configuração de logs
# =========================
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Cliente SQS para envio ao DLQ
sqs = boto3.client("sqs")
DLQ_URL = os.getenv("DLQ_URL", "https://sqs.us-east-1.amazonaws.com/123456789012/TOOL_DLQ")

# =========================
# Função fictícia de ingestão no KB
# =========================
def ingest_tool_output(tool_name: str, document_id: str, text: str, metadata: dict):
    logger.info(f"[INGEST] Iniciando ingestão no KB para {tool_name}, doc={document_id}")
    return {
        "status": "SUCCESS",
        "tool": tool_name,
        "document_id": document_id,
        "metadata": metadata,
        "text": text
    }

# =========================
# Envio para DLQ
# =========================
def send_to_dlq(event, error_message: str):
    try:
        logger.error(f"[DLQ] Enviando evento para DLQ devido a erro: {error_message}")
        sqs.send_message(
            QueueUrl=DLQ_URL,
            MessageBody=json.dumps({
                "original_event": event,
                "error": error_message
            })
        )
    except Exception as e:
        logger.critical(f"[DLQ] Falha ao enviar evento para DLQ: {e}")

# =========================
# Classificador simples
# =========================
def classify_text(text: str):
    rules = {
        "petição": ("Judicial", "Petição Inicial"),
        "sentença": ("Judicial", "Sentença"),
        "recurso": ("Judicial", "Recurso"),
        "tributo": ("Tributário", "Auto de Infração"),
        "contrato": ("Administrativo", "Contrato"),
    }
    text_lower = text.lower()
    for keyword, (ptype, subtype) in rules.items():
        if keyword in text_lower:
            return ptype, subtype, f"Classificado por palavra-chave: {keyword}"
    return "Outro", "Outro Documento", "Classificação padrão: nenhuma palavra-chave encontrada"

# =========================
# Lambda Handler
# =========================
def lambda_handler(event, context):
    logger.info(f"[START] TOOL_Classifier iniciado. Event recebido: {json.dumps(event)}")

    try:
        # Extrair parâmetros básicos
        case_id = event.get("CaseID", str(uuid.uuid4()))
        tenant_id = event.get("TenantID", "unknown")
        user_id = event.get("UserID", None)
        document_id = event.get("DocumentID", "unknown")
        text = event.get("text", "")
        metadata = event.get("metadata", {})
        s3key = event.get("S3Key", None)

        # Workflow info
        workflow_arn = event.get("WorkflowARN", "arn:aws:states:::default")
        config_source = event.get("ConfigSource", "Global")
        version = event.get("Version", "1.0")

        # Auditoria
        correlation_id = str(uuid.uuid4())
        timestamp = datetime.utcnow().isoformat()

        # Classificação
        process_type, subtype, agent_trace = classify_text(text)
        metadata["classification"] = subtype

        logger.info(f"[RESULT] Documento {document_id} classificado como: {subtype}")

        # Ingestão no KB
        result = ingest_tool_output(
            tool_name="TOOL_Classifier",
            document_id=document_id,
            text=f"Classificação do documento: {subtype}",
            metadata=metadata
        )

        logger.info(f"[INGEST] Resultado enviado ao Corpus: {json.dumps(result)}")

        # Retorno completo esperado pelo Step Function
        return {
            "status": "SUCCESS",
            "CaseID": case_id,
            "TenantID": tenant_id,
            "UserID": user_id,
            "ProcessType": process_type,
            "SubType": subtype,
            "PROCESS_TYPE_RULES": agent_trace,  # pode ser expandido futuramente
            "DocumentID": document_id,
            "S3Key": s3key,
            "Metadata": metadata,
            "WorkflowARN": workflow_arn,
            "ConfigSource": config_source,
            "Version": version,
            "CorrelationID": correlation_id,
            "Timestamp": timestamp,
            "AgentTrace": agent_trace
        }

    except ClientError as e:
        error_message = f"[ERROR] ClientError ao acessar recurso AWS: {str(e)}"
        logger.error(error_message)
        send_to_dlq(event, error_message)
        raise e

    except Exception as e:
        error_message = f"[ERROR] Falha inesperada: {str(e)}"
        logger.error(error_message)
        send_to_dlq(event, error_message)
        raise e

    finally:
        logger.info("[END] TOOL_Classifier finalizado.")
