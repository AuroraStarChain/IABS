#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_Judicial_Decision_Exporter_v3.py

Função:
- Consolida decisões judiciais (pós TOOL_CaseAccumulator)
- Integra via HTTP (API Gateway) com:
    • Tool_PJE_Adapter_v2
    • TOOL_SEI_Integracao_v3
    • TOOL_PrecedentResolver_v2
- Normaliza saída, grava em S3 + DynamoDB, publica SNS
- Fallback: gera dados simulados se integrações externas falharem

Autor: Aurora StarChain / IABS Multitenant SaaS
"""

import os
import json
import gzip
import time
import logging
import requests
from typing import Dict, Any

import boto3
from botocore.exceptions import ClientError

# -----------------------------
# Configuração
# -----------------------------
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
OUTPUT_S3_BUCKET = os.getenv("OUTPUT_S3_BUCKET", "")
EXPORT_DDB_TABLE = os.getenv("EXPORT_DDB_TABLE", "IABS_ExportedDecisions")
AUDIT_TABLE = os.getenv("AUDIT_TABLE", "IABS_AuditTrail")
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "")
GZIP_UPLOAD = os.getenv("GZIP_UPLOAD", "true").lower() == "true"

# Endpoints HTTP
PJE_ADAPTER_URL = os.getenv("PJE_ADAPTER_URL", "")
SEI_ADAPTER_URL = os.getenv("SEI_ADAPTER_URL", "")
PRECEDENT_RESOLVER_URL = os.getenv("PRECEDENT_RESOLVER_URL", "")

# Autenticação
API_KEY = os.getenv("API_KEY", "")
BEARER_TOKEN = os.getenv("BEARER_TOKEN", "")

# -----------------------------
# Inicialização AWS
# -----------------------------
logger = logging.getLogger("TOOL_Judicial_Decision_Exporter_v3")
logger.setLevel(LOG_LEVEL)

session = boto3.session.Session()
s3 = session.client("s3")
dynamodb = session.resource("dynamodb")
sns = session.client("sns")

def _table(name: str):
    return dynamodb.Table(name) if name else None

# -----------------------------
# Utilitários
# -----------------------------
def now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

def safe_json(obj):
    try:
        json.dumps(obj)
        return obj
    except Exception:
        return str(obj)

def gzip_bytes(data: bytes) -> bytes:
    return gzip.compress(data)

# -----------------------------
# Invocação genérica HTTP
# -----------------------------
def invoke_http(url: str, payload: dict, timeout: int = 10) -> dict:
    """Chama endpoint HTTP (POST) com headers seguros e fallback."""
    if not url:
        logger.debug("URL HTTP não configurada.")
        return {}
    try:
        headers = {"Content-Type": "application/json"}
        if API_KEY:
            headers["x-api-key"] = API_KEY
        if BEARER_TOKEN:
            headers["Authorization"] = f"Bearer {BEARER_TOKEN}"

        resp = requests.post(url, json=payload, headers=headers, timeout=timeout)
        if resp.status_code >= 200 and resp.status_code < 300:
            return resp.json()
        else:
            logger.warning(f"HTTP {resp.status_code} em {url}")
            return {"error": f"http_{resp.status_code}", "details": resp.text}
    except Exception as e:
        logger.exception(f"Erro HTTP em {url}")
        return {"error": "http_exception", "details": str(e)}

# -----------------------------
# Consolidação de decisão
# -----------------------------
def consolidate_decision(event: dict, pje_data: dict, sei_data: dict) -> dict:
    """Mescla dados de decisão judicial oriundos de PJe e SEI."""
    tenant = event["TenantID"]
    case_id = event["CaseID"]

    decision_text = pje_data.get("DecisionText") or sei_data.get("DecisionText") or event.get("DecisionText", "")
    decision_date = pje_data.get("DecisionDate") or sei_data.get("DecisionDate") or event.get("DecisionDate")
    judge = pje_data.get("Judge") or sei_data.get("Judge") or event.get("Judge")
    court = pje_data.get("Court") or sei_data.get("Court") or event.get("Court")
    resolution = pje_data.get("Resolution") or sei_data.get("Resolution") or event.get("Resolution")
    attachments = pje_data.get("Attachments") or sei_data.get("Attachments") or event.get("Attachments", [])

    metadata = {
        "source_pje": bool(pje_data),
        "source_sei": bool(sei_data),
        "ingestedAt": now_iso(),
        "correlation": event.get("CorrelationID")
    }

    return {
        "TenantID": tenant,
        "CaseID": case_id,
        "DecisionText": decision_text,
        "DecisionDate": decision_date,
        "Judge": judge,
        "Court": court,
        "Resolution": resolution,
        "Attachments": attachments,
        "Metadata": safe_json(metadata)
    }

# -----------------------------
# Persistência (S3 + DDB)
# -----------------------------
def store_in_s3(bucket: str, key: str, payload: dict, compress: bool = GZIP_UPLOAD) -> bool:
    if not bucket:
        logger.warning("OUTPUT_S3_BUCKET não configurado.")
        return False
    try:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        if compress:
            body = gzip_bytes(body)
            s3.put_object(Bucket=bucket, Key=key, Body=body,
                          ContentEncoding="gzip", ContentType="application/json")
        else:
            s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")
        logger.info(f"Arquivo salvo em s3://{bucket}/{key}")
        return True
    except ClientError:
        logger.exception("Erro ao gravar no S3.")
        return False

def write_export_ddb(table_name: str, item: dict) -> bool:
    if not table_name:
        logger.warning("EXPORT_DDB_TABLE não configurada.")
        return False
    try:
        _table(table_name).put_item(Item=safe_json(item))
        logger.debug(f"Export gravado no DynamoDB ({item.get('CaseID')})")
        return True
    except ClientError:
        logger.exception("Erro ao gravar export no DynamoDB.")
        return False

# -----------------------------
# Audit / SNS
# -----------------------------
def audit_log(action: str, tenant: str, case_id: str, status: str, details: dict):
    try:
        if AUDIT_TABLE:
            _table(AUDIT_TABLE).put_item(Item={
                "PK": f"AUDIT#{tenant}#{case_id}",
                "SortKey": f"{action}#{int(time.time())}",
                "Action": action,
                "Status": status,
                "Details": safe_json(details),
                "Timestamp": now_iso()
            })
    except Exception:
        logger.exception("Falha ao gravar audit_log (DynamoDB)")

    if SNS_TOPIC_ARN:
        try:
            sns.publish(
                TopicArn=SNS_TOPIC_ARN,
                Message=json.dumps({
                    "tenant": tenant,
                    "case_id": case_id,
                    "action": action,
                    "status": status,
                    "timestamp": now_iso()
                }),
                Subject=f"IABS Export {status}"
            )
        except Exception:
            logger.exception("Falha ao publicar audit_log (SNS)")

# -----------------------------
# Handler principal
# -----------------------------
def lambda_handler(event: Dict[str, Any], context=None) -> Dict[str, Any]:
    """Fluxo principal de exportação judicial via HTTP adapters."""
    logger.info("TOOL_Judicial_Decision_Exporter_v3 iniciado.")
    tenant = event.get("TenantID")
    case_id = event.get("CaseID")
    process_type = event.get("ProcessType", "Judicial")

    if not tenant or not case_id:
        return {"status": "error", "message": "TenantID e CaseID obrigatórios."}

    # 🔹 1. Coleta de dados dos adapters HTTP
    pje_data = invoke_http(PJE_ADAPTER_URL, event)
    sei_data = invoke_http(SEI_ADAPTER_URL, event)

    # 🔹 2. Fallback
