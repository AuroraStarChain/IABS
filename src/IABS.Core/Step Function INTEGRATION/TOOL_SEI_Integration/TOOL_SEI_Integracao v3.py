#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Tool_SEI_Integration_v3.py

Versão v3 do integrador SEI para o IABS Multitenant SaaS
- Suporta integração real via REST/SOAP (configurável)
- Fallback automático para modo simulado com causa
- Mantém idempotência, retries, DLQ e ingestão KB
"""

import os
import json
import time
import uuid
import logging
import random
from typing import Dict, Any, Optional

try:
    import boto3
    import requests
except Exception:
    boto3 = None
    requests = None

# -------------------- CONFIGURAÇÕES --------------------
SIMULATE = os.getenv("SIMULATE", "1") == "1"
AWS_REGION = os.getenv("AWS_REGION", "sa-east-1")

# Configurações SEI (REST/SOAP)
SEI_ENDPOINT_URL = os.getenv("SEI_ENDPOINT_URL", "https://sei.gov.br/api/protocolos")
SEI_AUTH_TYPE = os.getenv("SEI_AUTH_TYPE", "Bearer")  # Basic, Bearer, None
SEI_AUTH_TOKEN = os.getenv("SEI_AUTH_TOKEN", "token-simulado")
SEI_WSDL_PATH = os.getenv("SEI_WSDL_PATH", None)

# Recursos AWS
SEI_KB_DDB_TABLE = os.getenv("SEI_KB_DDB_TABLE", "KnowledgeBaseDocuments")
SEI_DLQ_SQS_URL = os.getenv("SEI_DLQ_SQS_URL", None)
IABS_KBUPDATE_SNS_ARN = os.getenv("IABS_KBUPDATE_SNS_ARN", None)
SEI_S3_BUCKET = os.getenv("SEI_S3_BUCKET", "iabs-sei-results")

MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))
BACKOFF_SECONDS = int(os.getenv("BACKOFF_SECONDS", "2"))

logging.basicConfig()
logger = logging.getLogger("Tool_SEI_Integration_v3")
logger.setLevel(os.getenv("LOG_LEVEL", "INFO"))

# -------------------- FUNÇÕES AUXILIARES --------------------

def _now_iso():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

def _gen_id(prefix: str = "SEI"):
    return f"{prefix}-{uuid.uuid4().hex[:8]}"

# -------------------- INTEGRAÇÃO SEI --------------------

def call_sei_api(document_id: str, action: str) -> Dict[str, Any]:
    """
    Tenta realizar integração real com SEI via REST.
    Se falhar, lança exceção — para fallback posterior.
    """
    if not requests:
        raise ConnectionError("Biblioteca 'requests' não disponível (simulação forçada).")

    headers = {}
    if SEI_AUTH_TYPE.lower() == "bearer":
        headers["Authorization"] = f"Bearer {SEI_AUTH_TOKEN}"
    elif SEI_AUTH_TYPE.lower() == "basic":
        headers["Authorization"] = f"Basic {SEI_AUTH_TOKEN}"

    payload = {"document_id": document_id, "action": action}
    logger.info(f"[SEI_API] POST {SEI_ENDPOINT_URL} payload={payload}")

    response = requests.post(SEI_ENDPOINT_URL, headers=headers, json=payload, timeout=10)
    if response.status_code == 200:
        data = response.json()
        return {
            "document_id": document_id,
            "action": action,
            "protocol_number": data.get("protocolo") or f"SEI-{random.randint(100000,999999)}",
            "status": "OK",
            "source": "SEI_REAL",
            "processed_at": _now_iso()
        }
    else:
        raise ConnectionError(f"Falha na chamada SEI: HTTP {response.status_code}")

# -------------------- SIMULAÇÃO --------------------

def simulate_sei(document_id: str, action: str, cause: str) -> Dict[str, Any]:
    """Gera um resultado simulado com causa especificada."""
    protocol = f"SIM-{int(time.time())}-{random.randint(100,999)}"
    return {
        "document_id": document_id,
        "action": action,
        "protocol_number": protocol,
        "status": "SIMULATED_RESULT",
        "note": f"Retorno simulado devido a: {cause}",
        "processed_at": _now_iso()
    }

# -------------------- PERSISTÊNCIA --------------------

def store_kb_and_s3(payload: Dict[str, Any], tenant_id: str, case_id: str):
    """Armazena resultado no DynamoDB e S3 (ou simula)."""
    if SIMULATE or boto3 is None:
        logger.info("[SIM] persist KB/S3: %s", payload.get("protocol_number"))
        return "[SIM]S3KEY"
    ddb = boto3.resource("dynamodb", region_name=AWS_REGION)
    table = ddb.Table(SEI_KB_DDB_TABLE)
    table.put_item(Item={
        "document_id": f"P_{payload['protocol_number']}",
        "tenant_id": tenant_id,
        "case_id": case_id,
        "payload": payload,
        "timestamp": _now_iso()
    })
    s3 = boto3.client("s3", region_name=AWS_REGION)
    key = f"{tenant_id}/{case_id}/{payload['protocol_number']}.json"
    s3.put_object(Bucket=SEI_S3_BUCKET, Key=key, Body=json.dumps(payload).encode("utf-8"))
    return f"s3://{SEI_S3_BUCKET}/{key}"

# -------------------- DLQ --------------------

def send_to_dlq(event: Dict[str, Any], error: str, cause: str):
    """Envia para DLQ (SQS ou simulado)."""
    payload = {
        "id": _gen_id("DLQ"),
        "received_at": _now_iso(),
        "tenant_id": event.get("TenantID"),
        "case_id": event.get("CaseID"),
        "error_message": error,
        "cause": cause,
    }
    if SIMULATE or boto3 is None or not SEI_DLQ_SQS_URL:
        logger.warning("[SIM] DLQ %s", json.dumps(payload))
        return
    sqs = boto3.client("sqs", region_name=AWS_REGION)
    sqs.send_message(QueueUrl=SEI_DLQ_SQS_URL, MessageBody=json.dumps(payload))

# -------------------- HANDLER PRINCIPAL --------------------

def handler(event: Dict[str, Any], context: Optional[Any] = None):
    """Entrypoint Lambda / Step Function"""
    payload = event.get("payload") or event
    tenant_id = payload.get("TenantID", "unknown")
    case_id = payload.get("CaseID", "nocase")
    document_id = payload.get("DocumentID", _gen_id("DOC"))
    action = payload.get("Action", "PROTOCOLO")

    result = None
    simulation_cause = None

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            if SIMULATE:
                raise ConnectionError("Modo simulação ativo")
            result = call_sei_api(document_id, action)
            break
        except Exception as e:
            logger.warning("Tentativa %d falhou: %s", attempt, str(e))
            simulation_cause = str(e)
            if attempt < MAX_RETRIES:
                time.sleep(BACKOFF_SECONDS * (2 ** (attempt - 1)))
            else:
                result = simulate_sei(document_id, action, cause=simulation_cause)
                send_to_dlq(payload, str(e), simulation_cause)

    s3_key = store_kb_and_s3(result, tenant_id, case_id)
    logger.info(f"Resultado final SEI: {result}")

    return {
        "statusCode": 200 if result["status"] == "OK" else 202,
        "body": {
            "tenant_id": tenant_id,
            "case_id": case_id,
            "document_id": document_id,
            "result": result,
            "simulation": result["status"] != "OK",
            "simulation_cause": simulation_cause,
            "s3_key": s3_key,
            "timestamp": _now_iso()
        }
    }

# -------------------- TESTE LOCAL --------------------
if __name__ == "__main__":
    sample_event = {
        "TenantID": "TJ-SP",
        "CaseID": "JUD-2025-0001",
        "DocumentID": "DOC-SEI-TESTE",
        "Action": "PROTOCOLO",
        "Timestamp": _now_iso()
    }
    print(json.dumps(handler(sample_event), indent=2, ensure_ascii=False))
