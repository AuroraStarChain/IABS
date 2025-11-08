 #!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_Judicial_Decision_Exporter_v4.py

Versão v4 - Exporter HTTP async com:
- suporte a WorkflowARN, AgentTrace, Version
- batch processing (lista de CaseIDs ou único CaseID)
- chamadas HTTP assíncronas a PJE, SEI e PrecedentResolver via aiohttp
- retry exponencial + jitter para chamadas HTTP
- logs diferenciados e audit trail
- persistência em S3 (gzip opcional) e DynamoDB
- publicação SNS de eventos (opcional)

Requisitos:
- Python 3.9+
- Dependências: boto3, aiohttp
  (colocar aiohttp como Lambda Layer ou empacotar no deployment package)

Handler: lambda_handler(event, context)

Entrada esperada (exemplos):
1) evento único:
{
  "TenantID": "TJ-SP",
  "CaseID": "CASE-2025-001",
  "ProcessType": "Judicial",
  "WorkflowARN": "...",
  "AgentTrace": "worker/123",
  "Version": "v1.2",
  "InvokePrecedentResolver": true
}

2) batch (lista de CaseIDs):
{
  "TenantID": "TJ-SP",
  "CaseIDs": ["CASE-2025-001", "CASE-2025-002"],
  "ProcessType": "Judicial",
  "WorkflowARN": "...",
  "AgentTrace": "worker/123",
  "Version": "v1.2",
  "InvokePrecedentResolver": true,
  "Concurrency": 4
}
"""

import os
import json
import gzip
import time
import logging
import asyncio
import random
from typing import Dict, Any, List, Optional, Tuple

import boto3
from botocore.exceptions import ClientError

# aiohttp é usado para chamadas HTTP assíncronas; requer layer ou pacote.
import aiohttp
from aiohttp import ClientResponseError

# -----------------------------
# Config / Environment variables
# -----------------------------
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
OUTPUT_S3_BUCKET = os.getenv("OUTPUT_S3_BUCKET", "")
EXPORT_DDB_TABLE = os.getenv("EXPORT_DDB_TABLE", "IABS_ExportedDecisions")
AUDIT_TABLE = os.getenv("AUDIT_TABLE", "IABS_AuditTrail")
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "")
GZIP_UPLOAD = os.getenv("GZIP_UPLOAD", "true").lower() == "true"

PJE_ADAPTER_URL = os.getenv("PJE_ADAPTER_URL", "")
SEI_ADAPTER_URL = os.getenv("SEI_ADAPTER_URL", "")
PRECEDENT_RESOLVER_URL = os.getenv("PRECEDENT_RESOLVER_URL", "")

API_KEY = os.getenv("API_KEY", "")
BEARER_TOKEN = os.getenv("BEARER_TOKEN", "")

# Timeouts and retry policy
HTTP_TIMEOUT_SECONDS = int(os.getenv("HTTP_TIMEOUT_SECONDS", "12"))
HTTP_MAX_RETRIES = int(os.getenv("HTTP_MAX_RETRIES", "3"))
HTTP_BASE_BACKOFF = float(os.getenv("HTTP_BASE_BACKOFF", "0.5"))  # seconds
CONCURRENCY_DEFAULT = int(os.getenv("CONCURRENCY_DEFAULT", "4"))

# -----------------------------
# Logging and AWS clients
# -----------------------------
logger = logging.getLogger("TOOL_Judicial_Decision_Exporter_v4")
logger.setLevel(LOG_LEVEL)

session = boto3.session.Session()
s3 = session.client("s3")
dynamodb = session.resource("dynamodb")
sns = session.client("sns")

def _table(name: str):
    return dynamodb.Table(name) if name else None

# -----------------------------
# Utilities
# -----------------------------
def now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

def safe_json(obj: Any):
    """Ensure JSON serializable - fallback to str."""
    try:
        json.dumps(obj)
        return obj
    except Exception:
        return str(obj)

def gzip_bytes(data: bytes) -> bytes:
    return gzip.compress(data)

# -----------------------------
# HTTP async helper with retry + jitter
# -----------------------------
async def _http_post_with_retry(session_http: aiohttp.ClientSession, url: str, payload: dict,
                                headers: dict, timeout: int = HTTP_TIMEOUT_SECONDS,
                                max_retries: int = HTTP_MAX_RETRIES,
                                base_backoff: float = HTTP_BASE_BACKOFF) -> Dict[str, Any]:
    """
    Faz POST assíncrono com retry exponencial + jitter.
    Retorna dict com resposta JSON ou dict contendo 'error' key.
    """
    if not url:
        return {}

    attempt = 0
    while True:
        attempt += 1
        try:
            # Timeout wrapper
            async with session_http.post(url, json=payload, headers=headers, timeout=timeout) as resp:
                text = await resp.text()
                if 200 <= resp.status < 300:
                    try:
                        return json.loads(text) if text else {}
                    except Exception:
                        # resposta não JSON
                        return {"result": text}
                else:
                    # resposta não 2xx -> tratar como erro transitório 5xx ou definitivo 4xx
                    logger.warning("HTTP %s returned status %s for url=%s", payload.get("CaseID"), resp.status, url)
                    # Para 4xx, não retry (cliente), exceto 429
                    if 400 <= resp.status < 500 and resp.status != 429:
                        return {"error": f"http_{resp.status}", "details": text}
                    # para 5xx ou 429, cair no retry abaixo
                    raise ClientResponseError(resp.request_info, resp.history, status=resp.status, message=text)
        except (ClientResponseError, aiohttp.ClientError, asyncio.TimeoutError) as exc:
            logger.warning("Attempt %d/%d HTTP error for %s: %s", attempt, max_retries, url, str(exc))
            if attempt >= max_retries:
                logger.error("Max retries reached for %s", url)
                return {"error": "http_exception", "details": str(exc)}
            # exponential backoff with jitter
            backoff = base_backoff * (2 ** (attempt - 1))
            jitter = random.uniform(0, backoff * 0.1)
            sleep_for = backoff + jitter
            await asyncio.sleep(sleep_for)
        except Exception as e:
            logger.exception("Unexpected HTTP exception: %s", e)
            return {"error": "http_unexpected", "details": str(e)}

# -----------------------------
# Async adapters calls (PJE / SEI / Precedent)
# -----------------------------
async def fetch_adapters_for_case(tenant: str, case_id: str, event_meta: dict,
                                  session_http: aiohttp.ClientSession) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """
    Executa chamadas PJE and SEI em paralelo para um case_id específico.
    Retorna (pje_data, sei_data) — ambos são dictionaries possivelmente com 'error' key.
    """
    headers = {"Content-Type": "application/json"}
    if API_KEY:
        headers["x-api-key"] = API_KEY
    if BEARER_TOKEN:
        headers["Authorization"] = f"Bearer {BEARER_TOKEN}"

    payload = {
        "TenantID": tenant,
        "CaseID": case_id,
        "ProcessType": event_meta.get("ProcessType"),
        "WorkflowARN": event_meta.get("WorkflowARN"),
        "AgentTrace": event_meta.get("AgentTrace"),
        "Version": event_meta.get("Version"),
        "CorrelationID": event_meta.get("CorrelationID")
    }

    tasks = []
    # PJE
    if PJE_ADAPTER_URL:
        tasks.append(_http_post_with_retry(session_http, PJE_ADAPTER_URL, payload, headers))
    else:
        tasks.append(asyncio.sleep(0, result={}))  # placeholder empty dict

    # SEI
    if SEI_ADAPTER_URL:
        tasks.append(_http_post_with_retry(session_http, SEI_ADAPTER_URL, payload, headers))
    else:
        tasks.append(asyncio.sleep(0, result={}))

    pje_data, sei_data = await asyncio.gather(*tasks)
    return pje_data or {}, sei_data or {}

async def invoke_precedent_resolver_for_case(tenant: str, case_id: str, process_type: str, text: str,
                                             session_http: aiohttp.ClientSession, threshold: float = 0.75) -> Dict[str, Any]:
    """
    Invoca o endpoint PrecedentResolver via HTTP async com retry.
    Retorna dict resposta ou dict com 'error'.
    """
    if not PRECEDENT_RESOLVER_URL:
        return {}
    headers = {"Content-Type": "application/json"}
    if API_KEY:
        headers["x-api-key"] = API_KEY
    if BEARER_TOKEN:
        headers["Authorization"] = f"Bearer {BEARER_TOKEN}"

    payload = {
        "TenantID": tenant,
        "CaseID": case_id,
        "ProcessType": process_type,
        "Text": text,
        "Threshold": threshold
    }
    return await _http_post_with_retry(session_http, PRECEDENT_RESOLVER_URL, payload, headers)

# -----------------------------
# Consolidation and persistence helpers (sync)
# -----------------------------
def consolidate_decision_from_adapters(event: dict, pje_data: dict, sei_data: dict) -> Dict[str, Any]:
    """
    Consolida os campos de decisão com prioridade PJE -> SEI -> event
    Também injeta WorkflowARN/AgentTrace/Version no metadata.
    """
    tenant = event["TenantID"]
    case_id = event["CaseID"]
    decision_text = pje_data.get("DecisionText") or sei_data.get("DecisionText") or event.get("DecisionText", "")
    decision_date = pje_data.get("DecisionDate") or sei_data.get("DecisionDate") or event.get("DecisionDate")
    judge = pje_data.get("Judge") or sei_data.get("Judge") or event.get("Judge")
    court = pje_data.get("Court") or sei_data.get("Court") or event.get("Court")
    resolution = pje_data.get("Resolution") or sei_data.get("Resolution") or event.get("Resolution")
    attachments = pje_data.get("Attachments") or sei_data.get("Attachments") or event.get("Attachments", [])

    metadata = {
        "source_pje": bool(pje_data and not pje_data.get("error")),
        "source_sei": bool(sei_data and not sei_data.get("error")),
        "ingestedAt": now_iso(),
        "correlation": event.get("CorrelationID"),
        "WorkflowARN": event.get("WorkflowARN"),
        "AgentTrace": event.get("AgentTrace"),
        "Version": event.get("Version")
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

def store_json_s3(bucket: str, key: str, payload: Dict[str, Any], compress: bool = GZIP_UPLOAD) -> bool:
    """Persist S3 (gzip optional) - sync"""
    if not bucket:
        logger.warning("OUTPUT_S3_BUCKET not configured")
        return False
    try:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        if compress:
            body = gzip_bytes(body)
            s3.put_object(Bucket=bucket, Key=key, Body=body, ContentEncoding="gzip", ContentType="application/json")
        else:
            s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")
        logger.debug("Saved s3://%s/%s", bucket, key)
        return True
    except ClientError:
        logger.exception("S3 put_object failed")
        return False

def write_export_record_ddb(table_name: str, item: Dict[str, Any]) -> bool:
    """Escreve o registro export (DynamoDB)."""
    if not table_name:
        logger.warning("EXPORT_DDB_TABLE not configured")
        return False
    try:
        _table(table_name).put_item(Item=safe_json(item))
        return True
    except ClientError:
        logger.exception("DynamoDB put_item failed")
        return False

def publish_audit_and_sns(action: str, tenant: str, case_id: str, status: str, details: Dict[str, Any]):
    """Grava audit (DDB) e publica SNS (se configurado)."""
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
        logger.exception("Failed to write audit")

    if SNS_TOPIC_ARN:
        try:
            sns.publish(
                TopicArn=SNS_TOPIC_ARN,
                Message=json.dumps({
                    "tenant": tenant,
                    "case_id": case_id,
                    "action": action,
                    "status": status,
                    "details": safe_json(details),
                    "timestamp": now_iso()
                }, ensure_ascii=False),
                Subject=f"IABS Export {action} {status}"
            )
        except Exception:
            logger.exception("Failed to publish SNS")

# -----------------------------
# Per-case workflow (async)
# -----------------------------
async def process_case(tenant: str, case_id: str, event_meta: dict, session_http: aiohttp.ClientSession,
                       semaphore: asyncio.Semaphore, invoke_precedent: bool, precedent_threshold: float) -> Dict[str, Any]:
    """
    Processa um único CaseID:
    - busca dados PJE/SEI (async)
    - consolida decisão
    - persiste em S3 e DDB
    - opcionalmente invoca PrecedentResolver (async)
    - retorna um resumo com status e motivos de fallback (se houver)
    """
    async with semaphore:
        logger.info("Starting process_case %s/%s", tenant, case_id)
        pje_data, sei_data = await fetch_adapters_for_case(tenant, case_id, event_meta, session_http)

        # determinar se ambos falharam
        pje_ok = bool(pje_data and not pje_data.get("error"))
        sei_ok = bool(sei_data and not sei_data.get("error"))
        fallback_reasons = []
        if not pje_ok and PJE_ADAPTER_URL:
            fallback_reasons.append("pje_failed")
        if not sei_ok and SEI_ADAPTER_URL:
            fallback_reasons.append("sei_failed")

        # se ambos falharem, usar fallback simulado
        if (not pje_ok) and (not sei_ok):
            logger.warning("Both adapters failed for %s/%s - using simulated decision", tenant, case_id)
            simulated = {
                "DecisionText": event_meta.get("DecisionText", "Decisão simulada (adapters indisponíveis)"),
                "DecisionDate": event_meta.get("DecisionDate", now_iso()),
                "Judge": event_meta.get("Judge", "Desconhecido"),
                "Court": event_meta.get("Court", "Desconhecido"),
                "Resolution": event_meta.get("Resolution", "Indefinida"),
                "Attachments": []
            }
            consolidated = consolidate_decision_from_adapters(event_meta, simulated, {})
            publish_audit_and_sns("export", tenant, case_id, "fallback_simulated", {"reasons": fallback_reasons})
        else:
            consolidated = consolidate_decision_from_adapters(event_meta, pje_data if pje_ok else {}, sei_data if sei_ok else {})
            publish_audit_and_sns("export", tenant, case_id, "consolidated", {"pje_ok": pje_ok, "sei_ok": sei_ok})

        # persist S3 + DDB
        s3_key = f"exports/{tenant}/{case_id}/decision_{int(time.time())}.json"
        s3_ok = store_json_s3(OUTPUT_S3_BUCKET, s3_key, consolidated)
        ddb_item = {
            "PK": f"EXPORT#{tenant}#{case_id}#{int(time.time())}",
            "TenantID": tenant,
            "CaseID": case_id,
            "S3Key": s3_key if s3_ok else None,
            "ExportedAt": now_iso(),
            "Consolidated": consolidated,
            "WorkflowARN": event_meta.get("WorkflowARN"),
            "AgentTrace": event_meta.get("AgentTrace"),
            "Version": event_meta.get("Version"),
            "FallbackReasons": fallback_reasons
        }
        ddb_ok = write_export_record_ddb(EXPORT_DDB_TABLE, ddb_item)
        if not (s3_ok or ddb_ok):
            publish_audit_and_sns("export_persist", tenant, case_id, "error", {"s3_ok": s3_ok, "ddb_ok": ddb_ok})
            # continuar para não travar batch

        # invoke precedent resolver if requested
        precedent_resp = {}
        if invoke_precedent and PRECEDENT_RESOLVER_URL:
            text_for_resolver = consolidated.get("DecisionText", "")
            # chama o resolver
            precedent_resp = await invoke_precedent_resolver_for_case(tenant, case_id, event_meta.get("ProcessType", "Judicial"), text_for_resolver, session_http, precedent_threshold)
            if precedent_resp.get("error"):
                publish_audit_and_sns("precedent_invoke", tenant, case_id, "error", precedent_resp)
            else:
                publish_audit_and_sns("precedent_invoke", tenant, case_id, "ok", {"matches": len(precedent_resp.get("SimilarCases", []))})

        # montar retorno por caso
        result = {
            "TenantID": tenant,
            "CaseID": case_id,
            "S3Key": s3_key if s3_ok else None,
            "DDBWritten": ddb_ok,
            "Fallback": bool(fallback_reasons),
            "FallbackReasons": fallback_reasons,
            "PrecedentResponse": precedent_resp
        }
        logger.info("Finished process_case %s/%s status fallback=%s", tenant, case_id, bool(fallback_reasons))
        return result

# -----------------------------
# Entrypoint (sync) - orquestra asyncio
# -----------------------------
def lambda_handler(event: Dict[str, Any], context=None) -> Dict[str, Any]:
    """
    Handler principal:
    - aceita payload com TenantID e CaseID único ou lista CaseIDs
    - aceita meta: ProcessType, WorkflowARN, AgentTrace, Version, CorrelationID
    - controla concurrency (default via CONCURRENCY_DEFAULT)
    """
    logger.info("TOOL_Judicial_Decision_Exporter_v4 invoked keys=%s", list(event.keys()))
    tenant = event.get("TenantID")
    # suportar CaseIDs (lista) ou single CaseID
    case_ids = event.get("CaseIDs") or ([event.get("CaseID")] if event.get("CaseID") else [])
    if not tenant or not case_ids:
        return {"status": "error", "message": "TenantID and CaseID(s) required"}

    # meta info
    event_meta = {
        "ProcessType": event.get("ProcessType", "Judicial"),
        "WorkflowARN": event.get("WorkflowARN"),
        "AgentTrace": event.get("AgentTrace"),
        "Version": event.get("Version"),
        "CorrelationID": event.get("CorrelationID"),
        # allow DecisionText/Date etc to be used as fallback for simulated
        "DecisionText": event.get("DecisionText"),
        "DecisionDate": event.get("DecisionDate"),
        "Judge": event.get("Judge"),
        "Court": event.get("Court"),
        "Resolution": event.get("Resolution")
    }
    invoke_precedent = bool(event.get("InvokePrecedentResolver", False))
    precedent_threshold = float(event.get("Threshold", 0.75))
    concurrency = int(event.get("Concurrency", CONCURRENCY_DEFAULT))

    # run asyncio loop
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    results = loop.run_until_complete(_run_batch_export(tenant, case_ids, event_meta, concurrency, invoke_precedent, precedent_threshold))
    loop.close()

    # retorno resumido
    summary = {
        "status": "ok",
        "TenantID": tenant,
        "TotalCases": len(case_ids),
        "Results": results,
        "Timestamp": now_iso()
    }
    return summary

async def _run_batch_export(tenant: str, case_ids: List[str], event_meta: dict, concurrency: int,
                            invoke_precedent: bool, precedent_threshold: float) -> List[Dict[str, Any]]:
    """
    Orquestra execução paralela assíncrona com limite de concurrency.
    """
    connector = aiohttp.TCPConnector(limit_per_host=concurrency)
    timeout = aiohttp.ClientTimeout(total=None, sock_connect=HTTP_TIMEOUT_SECONDS, sock_read=HTTP_TIMEOUT_SECONDS)
    sem = asyncio.Semaphore(concurrency)
    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session_http:
        tasks = [process_case(tenant, cid, event_meta, session_http, sem, invoke_precedent, precedent_threshold) for cid in case_ids]
        # gather results with concurrency already controlled by semaphore
        results = await asyncio.gather(*tasks, return_exceptions=False)
        return results

# -----------------------------
# Local testing (if run as script)
# -----------------------------
if __name__ == "__main__":
    sample_event_single = {
        "TenantID": "TJ-SP",
        "CaseID": "CASE-2025-123",
        "ProcessType": "Judicial",
        "WorkflowARN": "arn:aws:states:region:acct:stateMachine:ORQUESTRA",
        "AgentTrace": "worker-12",
        "Version": "v4",
        "InvokePrecedentResolver": False
    }
    # Single-case test
    print(json.dumps(lambda_handler(sample_event_single), indent=2, ensure_ascii=False))

    # Batch test
    sample_event_batch = {
        "TenantID": "TJ-SP",
        "CaseIDs": ["CASE-2025-123", "CASE-2025-124", "CASE-2025-125"],
        "ProcessType": "Judicial",
        "Concurrency": 3,
        "InvokePrecedentResolver": False
    }
    print(json.dumps(lambda_handler(sample_event_batch), indent=2, ensure_ascii=False))
