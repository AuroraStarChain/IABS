#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_Judicial_Decision_Exporter_v2.py

Função:
- Consolida decisões judiciais (pós TOOL_CaseAccumulator)
- Integra via HTTP (API Gateway) com Tool_PJE_Adapter_v2 e TOOL_SEI_Integracao_v3
- Normaliza saída, grava em S3 + DynamoDB, publica SNS
- Opcional: invoca TOOL_PrecedentResolver_v2 via HTTP
- Fallback: gera dados simulados se integrações externas falharem

Requisitos:
- requests==2.x
- boto3==1.x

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
# Configurações e env vars
# -----------------------------
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
OUTPUT_S3_BUCKET = os.getenv("OUTPUT_S3_BUCKET", "")
EXPORT_DDB_TABLE = os.getenv("EXPORT_DDB_TABLE", "IABS_ExportedDecisions")
AUDIT_TABLE = os.getenv("AUDIT_TABLE", "IABS_AuditTrail")
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "")
GZIP_UPLOAD = os.getenv("GZIP_UPLOAD", "true").lower() == "true"

# Endpoints HTTP (API Gateway)
PJE_ADAPTER_URL = os.getenv("PJE_ADAPTER_URL", "")
SEI_ADAPTER_URL = os.getenv("SEI_ADAPTER_URL", "")
PRECEDENT_RESOLVER_URL = os.getenv("PRECEDENT_RESOLVER_URL", "")

# Autenticação (API Key ou Bearer Token)
API_KEY = os.getenv("API_KEY", "")
BEARER_TOKEN = os.getenv("BEARER_TOKEN", "")

# -----------------------------
# Logging e AWS clients
# -----------------------------
logger = logging.getLogger("TOOL_Judicial_Decision_Exporter_v2")
logger.setLevel(LOG_LEVEL)

session = boto3.session.Session()
s3 = session.client("s3")
dynamodb = session.resource("dynamodb")
sns = session.client("sns")

# -----------------------------
# Funções auxiliares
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

def _table(name: str):
    return dynamodb.Table(name) if name else None

# -----------------------------
# Função HTTP genérica
# -----------------------------
def invoke_http_adapter(url: str, payload: dict, headers: dict = None, timeout: int = 10) -> dict:
    """Invoca um adapter via HTTP POST com autenticação e fallback seguro."""
    if not url:
        logger.debug("Adapter URL não configurado.")
        return {}
    try:
        # Headers básicos
        req_headers = {"Content-Type": "application/json"}
        if API_KEY:
            req_headers["x-api-key"] = API_KEY
        if BEARER_TOKEN:
            req_headers["Authorization"] = f"Bearer {BEARER_TOKEN}"
        if headers:
            req_headers.update(headers)

        logger.debug(f"Invocando adapter HTTP: {url}")
        resp = requests.post(url, json=payload, headers=req_headers, timeout=timeout)

        if resp.status_code >= 200 and resp.status_code < 300:
            return resp.json()
        else:
            logger.warning(f"Adapter HTTP retornou {resp.status_code}: {url}")
            return {"error": f"http_{resp.status_code}", "details": resp.text}
    except Exception as e:
        logger.exception(f"Erro HTTP adapter {url}")
        return {"error": "http_exception", "details": str(e)}

# -----------------------------
# Funções de consolidação
# -----------------------------
def consolidate_decision(event: dict, pje_data: dict, sei_data: dict) -> dict:
    """Consolida campos principais das decisões."""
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

    consolidated = {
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
    return consolidated

# -----------------------------
# Persistência (S3 + DynamoDB)
# -----------------------------
def store_in_s3(bucket: str, key: str, payload: dict, compress: bool = GZIP_UPLOAD) -> bool:
    """Salva JSON em S3."""
    if not bucket:
        logger.warning("OUTPUT_S3_BUCKET não configurado; ignorando upload.")
        return False
    try:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        if compress:
            body = gzip_bytes(body)
            s3.put_object(Bucket=bucket, Key=key, Body=body,
                          ContentEncoding="gzip", ContentType="application/json")
        else:
            s3.put_object(Bucket=bucket, Key=key, Body=body,
                          ContentType="application/json")
        logger.info(f"Arquivo salvo: s3://{bucket}/{key}")
        return True
    except ClientError:
        logger.exception("Erro ao gravar em S3.")
        return False

def write_export_ddb(table_name: str, item: dict) -> bool:
    if not table_name:
        logger.warning("EXPORT_DDB_TABLE não configurada; ignorando.")
        return False
    try:
        tbl = _table(table_name)
        tbl.put_item(Item=safe_json(item))
        logger.debug(f"Registro DynamoDB salvo: {item.get('CaseID')}")
        return True
    except ClientError:
        logger.exception("Erro ao gravar export no DynamoDB.")
        return False

# -----------------------------
# Audit & Notificação
# -----------------------------
def audit_log(action: str, tenant: str, case_id: str, status: str, details: dict):
    try:
        if AUDIT_TABLE:
            tbl = _table(AUDIT_TABLE)
            tbl.put_item(Item={
                "PK": f"AUDIT#{tenant}#{case_id}",
                "SortKey": f"{action}#{int(time.time())}",
                "Action": action,
                "Status": status,
                "Details": safe_json(details),
                "Timestamp": now_iso()
            })
    except Exception:
        logger.exception("Falha audit_log (DynamoDB)")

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
            logger.exception("Falha audit_log (SNS)")

# -----------------------------
# Handler principal
# -----------------------------
def lambda_handler(event: Dict[str, Any], context=None) -> Dict[str, Any]:
    """Executa fluxo de exportação de decisão judicial via HTTP adapters."""
    logger.info("TOOL_Judicial_Decision_Exporter_v2 iniciado.")
    tenant = event.get("TenantID")
    case_id = event.get("CaseID")
    process_type = event.get("ProcessType", "Judicial")

    if not tenant or not case_id:
        return {"status": "error", "message": "TenantID e CaseID obrigatórios."}

    # Fetch PJe e SEI
    pje_data = invoke_http_adapter(PJE_ADAPTER_URL, event)
    sei_data = invoke_http_adapter(SEI_ADAPTER_URL, event)

    if (not pje_data or pje_data.get("error")) and (not sei_data or sei_data.get("error")):
        logger.warning("Falha em ambos adapters; gerando fallback simulado.")
        simulated = {
            "DecisionText": "Decisão simulada (dados externos indisponíveis).",
            "DecisionDate": now_iso(),
            "Judge": "Desconhecido",
            "Court": "Desconhecido",
            "Resolution": "Indefinida"
        }
        consolidated = consolidate_decision(event, simulated, {})
        audit_log("export", tenant, case_id, "fallback", {"reason": "adapters_failed"})
    else:
        consolidated = consolidate_decision(event, pje_data, sei_data)
        audit_log("export", tenant, case_id, "ok", {"pje": bool(pje_data), "sei": bool(sei_data)})

    # Persistência
    s3_key = f"exports/{tenant}/{case_id}/decision_{int(time.time())}.json"
    s3_ok = store_in_s3(OUTPUT_S3_BUCKET, s3_key, consolidated)
    ddb_ok = write_export_ddb(EXPORT_DDB_TABLE, {
        "PK": f"EXPORT#{tenant}#{case_id}",
        "TenantID": tenant,
        "CaseID": case_id,
        "S3Key": s3_key if s3_ok else None,
        "ExportedAt": now_iso(),
        "Consolidated": consolidated
    })

    # Invocar precedentes (HTTP)
    precedent_resp = {}
    if event.get("InvokePrecedentResolver") and PRECEDENT_RESOLVER_URL:
        precedent_resp = invoke_http_adapter(PRECEDENT_RESOLVER_URL, {
            "TenantID": tenant,
            "CaseID": case_id,
            "ProcessType": process_type,
            "Text": consolidated.get("DecisionText")
        })
        audit_log("precedent_invoke", tenant, case_id, "ok", {"summary": str(precedent_resp)[:100]})

    result = {
        "status": "ok" if (s3_ok or ddb_ok) else "partial",
        "TenantID": tenant,
        "CaseID": case_id,
        "S3Key": s3_key if s3_ok else None,
        "PrecedentResponse": precedent_resp
    }
    audit_log("export_finalize", tenant, case_id, result["status"]()_
