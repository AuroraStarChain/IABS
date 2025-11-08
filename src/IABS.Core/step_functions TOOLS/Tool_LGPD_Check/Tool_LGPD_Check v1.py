#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import json
import boto3
import os
import time
import uuid
import re
from datetime import datetime
from botocore.exceptions import ClientError

# =========================
# AWS Clients
# =========================
comprehend = boto3.client("comprehend", region_name=os.getenv("AWS_REGION", "us-east-1"))
sagemaker = boto3.client("sagemaker-runtime", region_name=os.getenv("AWS_REGION", "us-east-1"))
bedrock = boto3.client("bedrock-runtime", region_name=os.getenv("AWS_REGION", "us-east-1"))
bedrock_agent = boto3.client("bedrock-agent-runtime", region_name=os.getenv("AWS_REGION", "us-east-1"))
lambda_client = boto3.client("lambda", region_name=os.getenv("AWS_REGION", "us-east-1"))
s3 = boto3.client("s3", region_name=os.getenv("AWS_REGION", "us-east-1"))
sns = boto3.client("sns", region_name=os.getenv("AWS_REGION", "us-east-1"))
qldb = boto3.client("qldb-session", region_name=os.getenv("AWS_REGION", "us-east-1"))

# =========================
# Variáveis de ambiente
# =========================
TOOL_CORPUS_LAMBDA = os.getenv("TOOL_CORPUS_LAMBDA_NAME", "TOOL_Corpus")
QLDB_LEDGER = os.getenv("QLDB_LEDGER_NAME", "IABS_AuditLedger")
SNS_TOPIC_ERRORS = os.getenv("TOPIC_ARN_ERRORS")
BERTIMBAU_ENDPOINT = os.getenv("BERTIMBAU_ENDPOINT", "bertimbau-endpoint")
BEDROCK_MODEL = os.getenv("BEDROCK_MODEL", "anthropic.claude-3-sonnet-20240229-v1:0")
BEDROCK_KB_ID = os.getenv("BEDROCK_KB_CORPUS_ID", "kb-corpus-juridico")

MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))
BASE_SLEEP = float(os.getenv("BASE_SLEEP", "0.8"))

# =========================
# Regex fallback para PII
# =========================
PII_REGEX = {
    "CPF": r"\b\d{3}\.\d{3}\.\d{3}-\d{2}\b",
    "RG": r"\b\d{1,2}\.\d{3}\.\d{3}-[0-9X]\b",
    "Email": r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b",
    "Telefone": r"\b\(?\d{2}\)?\s?\d{4,5}-\d{4}\b"
}

# =========================
# Funções auxiliares
# =========================
def retry_with_backoff(func, *args, **kwargs):
    attempt = 0
    while attempt < MAX_RETRIES:
        try:
            return func(*args, **kwargs)
        except ClientError as e:
            attempt += 1
            code = e.response["Error"].get("Code", "")
            if attempt >= MAX_RETRIES or code not in ["ThrottlingException", "ServiceUnavailable"]:
                raise
            time.sleep(BASE_SLEEP * (2 ** attempt))
        except Exception:
            attempt += 1
            if attempt >= MAX_RETRIES:
                raise
            time.sleep(BASE_SLEEP * (2 ** attempt))

def load_text_from_s3(s3_key: str):
    bucket, key = s3_key.split("/", 1)
    obj = s3.get_object(Bucket=bucket, Key=key)
    return obj["Body"].read().decode("utf-8")

def publish_error_to_sns(error_payload):
    if SNS_TOPIC_ERRORS:
        sns.publish(TopicArn=SNS_TOPIC_ERRORS, Message=json.dumps(error_payload))

def log_to_qldb(case_id, tenant_id, document_id, result, correlation_id):
    statement = {
        "CaseID": case_id,
        "TenantID": tenant_id,
        "DocumentID": document_id,
        "Tool": "TOOL_LGPD_Check",
        "Result": result,
        "CorrelationID": correlation_id,
        "Timestamp": datetime.utcnow().isoformat() + "Z"
    }
    print(f"[QLDB LOG] {json.dumps(statement)}")

# =========================
# Detecção de PII
# =========================
def detect_pii_comprehend(text: str, language="pt"):
    try:
        response = comprehend.detect_pii_entities(Text=text, LanguageCode=language)
        return response.get("Entities", [])
    except Exception as e:
        print(f"[Comprehend] erro: {e}")
        return []

def detect_pii_regex(text: str):
    results = []
    for tipo, pattern in PII_REGEX.items():
        for match in re.finditer(pattern, text):
            results.append({
                "Type": tipo,
                "BeginOffset": match.start(),
                "EndOffset": match.end(),
                "Text": match.group()
            })
    return results

# =========================
# Consulta ao Corpus Jurídico Inteligente (Bedrock KB)
# =========================
def query_corpus_kb(query_text: str, top_k: int = 3):
    try:
        response = bedrock_agent.retrieve(
            knowledgeBaseId=BEDROCK_KB_ID,
            retrievalQuery={"text": query_text},
            retrievalConfiguration={"vectorSearchConfiguration": {"numberOfResults": top_k}}
        )
        return [doc["content"]["text"] for doc in response.get("retrievalResults", [])]
    except Exception as e:
        print(f"[KB] erro: {e}")
        return []

# =========================
# Lambda Handler
# =========================
def lambda_handler(event, context):
    try:
        case_id = event.get("CaseID") or str(uuid.uuid4())
        tenant_id = event.get("TenantID") or "unknown"
        doc_id = event.get("DocumentID") or f"lgpd_{uuid.uuid4()}"
        correlation_id = str(uuid.uuid4())

        texto = event.get("texto") or event.get("text")
        if not texto:
            s3_key = event.get("S3Key")
            if not s3_key:
                return {"statusCode": 400, "body": json.dumps({"erro": "Campo 'texto' ou 'S3Key' é obrigatório."})}
            texto = load_text_from_s3(s3_key)

        # 1) Detectar PII
        entities = detect_pii_comprehend(texto)
        regex_entities = detect_pii_regex(texto)
        all_entities = entities + regex_entities

        violations = []
        for ent in all_entities:
            tipo = ent.get("Type")
            trecho = ent.get("Text", texto[ent.get("BeginOffset", 0):ent.get("EndOffset", 0)])
            referencias = query_corpus_kb(f"LGPD: uso indevido de {tipo} em documentos públicos")
            violacao = {
                "tipo": tipo,
                "trecho": trecho,
                "posicao": [ent.get("BeginOffset"), ent.get("EndOffset")],
                "referencias_legais": referencias,
                "recomendacoes": [
                    f"Anonimizar ou pseudonimizar {tipo} antes da publicação.",
                    "Garantir base legal para tratamento conforme LGPD."
                ]
            }
            violations.append(violacao)

        output = {
            "status": "SUCCESS",
            "CaseID": case_id,
            "TenantID": tenant_id,
            "DocumentID": doc_id,
            "TotalViolacoes": len(violations),
            "Violacoes": violations,
            "CorrelationID": correlation_id,
            "Timestamp": datetime.utcnow().isoformat() + "Z"
        }

        # Auditoria
        log_to_qldb(case_id, tenant_id, doc_id, output, correlation_id)

        return {"statusCode": 200, "body": json.dumps(output, ensure_ascii=False)}

    except Exception as e:
        error_message = str(e)
        publish_error_to_sns({"erro": error_message, "evento": event})
        return {"statusCode": 500, "body": json.dumps({"erro": error_message})}
    except Exception as e:
        logger.error(f"Falha ao enviar para DLQ: {e}")      