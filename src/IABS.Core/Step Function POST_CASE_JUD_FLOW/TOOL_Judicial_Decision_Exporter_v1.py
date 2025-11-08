#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_Judicial_Decision_Exporter_v1.py

Função:
- Consolida decisões judiciais para um CaseID (pós TOOL_CaseAccumulator)
- Consome/adapta informações via Tool_PJE_Adapter_v2 e TOOL_SEI_Integracao_v3
- Normaliza saída, salva em S3 + DynamoDB, publica SNS
- Opcional: invoca TOOL_PrecedentResolver_v2 para enriquecer com precedentes
- Fallback: gera dados simulados caso integrações externas falhem

Como usar:
- Handler Lambda: lambda_handler(event, context)
- Evento esperado (exemplo 2STE minimal):
  {
    "TenantID": "TJ-SP",
    "CaseID": "CASE-2025-123",
    "ProcessType": "Judicial",
    "CorrelationID": "...",
    "InvokePrecedentResolver": true  # opcional
  }

Variáveis de ambiente necessárias (configure na Lambda):
- PJE_ADAPTER_LAMBDA          -> nome ARN/alias do Lambda Tool_PJE_Adapter_v2 (opcional)
- SEI_ADAPTER_LAMBDA          -> nome ARN/alias do Lambda TOOL_SEI_Integracao_v3 (opcional)
- OUTPUT_S3_BUCKET            -> bucket para gravação de JSON consolidados
- EXPORT_DDB_TABLE            -> tabela DynamoDB para registros exportados
- AUDIT_TABLE                 -> tabela DynamoDB para audit trail (opcional)
- PRECEDENT_RESOLVER_LAMBDA   -> Lambda name/ARN para TOOL_PrecedentResolver_v2 (opcional)
- SNS_TOPIC_ARN               -> Topic ARN para notificações (opcional)
- GZIP_UPLOAD                 -> "true" / "false" (default true) - comprime JSON no S3
- LOG_LEVEL                   -> INFO / DEBUG
"""

import os
import json
import gzip
import time
import logging
from typing import Dict, Any, Optional

import boto3
from botocore.exceptions import ClientError

# -------------------------
# Config / env
# -------------------------
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
PJE_ADAPTER_LAMBDA = os.getenv("PJE_ADAPTER_LAMBDA", "")  # ex: "Tool_PJE_Adapter_v2"
SEI_ADAPTER_LAMBDA = os.getenv("SEI_ADAPTER_LAMBDA", "")  # ex: "TOOL_SEI_Integracao_v3"
OUTPUT_S3_BUCKET = os.getenv("OUTPUT_S3_BUCKET", "")
EXPORT_DDB_TABLE = os.getenv("EXPORT_DDB_TABLE", "IABS_ExportedDecisions")
AUDIT_TABLE = os.getenv("AUDIT_TABLE", "IABS_AuditTrail")
PRECEDENT_RESOLVER_LAMBDA = os.getenv("PRECEDENT_RESOLVER_LAMBDA", "")
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "")
GZIP_UPLOAD = os.getenv("GZIP_UPLOAD", "true").lower() == "true"

# -------------------------
# Logging e AWS clients
# -------------------------
logger = logging.getLogger("TOOL_Judicial_Decision_Exporter_v1")
logger.setLevel(LOG_LEVEL)

session = boto3.session.Session()
lambda_client = session.client("lambda")
s3 = session.client("s3")
dynamodb = session.resource("dynamodb")
sns = session.client("sns")

# tabelas DynamoDB (lazy)
def _table(name: str):
    return dynamodb.Table(name) if name else None

# -------------------------
# Utilitários
# -------------------------
def now_iso():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

def safe_json(obj: Any) -> Any:
    """Garante serializável JSON (fallback para str)."""
    try:
        json.dumps(obj)
        return obj
    except Exception:
        return str(obj)

def gzip_bytes(data: bytes) -> bytes:
    return gzip.compress(data)

# -------------------------
# Validação do evento 2STE
# -------------------------
def validate_event(event: Dict[str, Any]) -> Optional[str]:
    """Valida mínimos do evento 2STE."""
    if not event.get("TenantID"):
        return "TenantID is required"
    if not event.get("CaseID"):
        return "CaseID is required"
    return None

# -------------------------
# Chamadas aos Adapters (PJe / SEI) via Lambda invoke
# -------------------------
def invoke_adapter_lambda(lambda_name: str, payload: Dict[str, Any], invocation_type="RequestResponse") -> Dict[str, Any]:
    """Invoca o adapter Lambda e retorna payload decodificado (ou lança)."""
    if not lambda_name:
        raise ValueError("Adapter lambda name not configured")
    logger.debug("Invocando adapter %s com payload keys=%s", lambda_name, list(payload.keys()))
    try:
        resp = lambda_client.invoke(FunctionName=lambda_name, InvocationType=invocation_type, Payload=json.dumps(payload).encode("utf-8"))
        if "FunctionError" in resp:
            # erro no adapter
            logger.warning("Adapter lambda %s retornou FunctionError", lambda_name)
            text = resp.get("Payload").read().decode("utf-8", errors="ignore")
            logger.debug("Payload error: %s", text)
            return {"error": "function_error", "details": text}
        body = resp["Payload"].read().decode("utf-8")
        try:
            return json.loads(body)
        except Exception:
            # adapter pode retornar string; encapsular
            return {"result": body}
    except ClientError as e:
        logger.exception("Erro invocando lambda adapter %s : %s", lambda_name, e)
        return {"error": "invoke_exception", "details": str(e)}

# -------------------------
# Fetch / Consolidação de decisão
# -------------------------
def fetch_from_pje(event: Dict[str, Any]) -> Dict[str, Any]:
    """Obtem dados do PJe via adapter (se configurado)."""
    if not PJE_ADAPTER_LAMBDA:
        logger.debug("PJE adapter não configurado; retornando vazio")
        return {}
    payload = {
        "TenantID": event["TenantID"],
        "CaseID": event["CaseID"],
        "CorrelationID": event.get("CorrelationID")
    }
    return invoke_adapter_lambda(PJE_ADAPTER_LAMBDA, payload)

def fetch_from_sei(event: Dict[str, Any]) -> Dict[str, Any]:
    """Obtem dados do SEI via adapter (se configurado)."""
    if not SEI_ADAPTER_LAMBDA:
        logger.debug("SEI adapter não configurado; retornando vazio")
        return {}
    payload = {
        "TenantID": event["TenantID"],
        "CaseID": event["CaseID"],
        "CorrelationID": event.get("CorrelationID")
    }
    return invoke_adapter_lambda(SEI_ADAPTER_LAMBDA, payload)

def consolidate_decision(event: Dict[str, Any], pje_data: Dict[str, Any], sei_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Consolida campos de saída:
    - CaseID, TenantID, DecisionText, DecisionDate, Judge, Court, Resolution, Attachments[], Metadata
    - Normaliza campos vindos de PJe/SEI (fallback para dados do event)
    """
    tenant = event["TenantID"]
    case_id = event["CaseID"]
    # Prioridade: PJe -> SEI -> event
    decision_text = (pje_data.get("DecisionText") or sei_data.get("DecisionText") or event.get("DecisionText") or "")
    decision_date = (pje_data.get("DecisionDate") or sei_data.get("DecisionDate") or event.get("DecisionDate"))
    judge = (pje_data.get("Judge") or sei_data.get("Judge") or event.get("Judge"))
    court = (pje_data.get("Court") or sei_data.get("Court") or event.get("Court"))
    resolution = (pje_data.get("Resolution") or sei_data.get("Resolution") or event.get("Resolution"))
    attachments = (pje_data.get("Attachments") or sei_data.get("Attachments") or event.get("Attachments") or [])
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

# -------------------------
# Persistência (S3 + DynamoDB)
# -------------------------
def store_in_s3(bucket: str, key: str, payload: Dict[str, Any], compress: bool = GZIP_UPLOAD) -> bool:
    """Salva JSON em S3; compressão gzip opcional."""
    if not bucket:
        logger.warning("OUTPUT_S3_BUCKET não configurado; pulando S3")
        return False
    try:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        if compress:
            body = gzip_bytes(body)
            s3.put_object(Bucket=bucket, Key=key, Body=body, ContentEncoding="gzip", ContentType="application/json")
        else:
            s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")
        logger.debug("Persistido em S3 s3://%s/%s", bucket, key)
        return True
    except ClientError:
        logger.exception("Erro salvando em S3")
        return False

def write_export_ddb(table_name: str, item: Dict[str, Any]) -> bool:
    """Escreve registro de export no DynamoDB."""
    if not table_name:
        logger.warning("EXPORT_DDB_TABLE não configurada; pulando DDB")
        return False
    try:
        tbl = _table(table_name)
        tbl.put_item(Item=safe_json(item))
        logger.debug("Registro export DDB gravado (CaseID=%s)", item.get("CaseID"))
        return True
    except ClientError:
        logger.exception("Erro gravando tabela de export")
        return False

# -------------------------
# Invocar PrecedentResolver (opcional)
# -------------------------
def invoke_precedent_resolver(event: Dict[str, Any], consolidated: Dict[str, Any]) -> Dict[str, Any]:
    """Invoca TOOL_PrecedentResolver_v2 (lambda) se configurado; retorna resposta ou {}."""
    if not PRECEDENT_RESOLVER_LAMBDA:
        logger.debug("PRECEDENT_RESOLVER_LAMBDA não configurado; pulando")
        return {}
    payload = {
        "TenantID": consolidated["TenantID"],
        "CaseID": consolidated["CaseID"],
        "ProcessType": event.get("ProcessType", "Judicial"),
        "Text": consolidated.get("DecisionText"),
        "CorrelationID": event.get("CorrelationID")
    }
    resp = invoke_adapter_lambda(PRECEDENT_RESOLVER_LAMBDA, payload)
    return resp

# -------------------------
# Audit / SNS
# -------------------------
def audit_log(action: str, tenant: str, case_id: str, status: str, details: Dict[str, Any]):
    """Grava audit em AUDIT_TABLE (se configurado) e publica SNS (opcional)."""
    # DynamoDB audit
    try:
        if AUDIT_TABLE:
            tbl = _table(AUDIT_TABLE)
            item = {
                "PK": f"AUDIT#{tenant}#{case_id}",
                "SortKey": f"{action}#{int(time.time())}",
                "Action": action,
                "Status": status,
                "Details": safe_json(details),
                "Timestamp": now_iso()
            }
            tbl.put_item(Item=item)
    except Exception:
        logger.exception("Falha ao gravar audit table")

    # SNS notification (opcional)
    try:
        if SNS_TOPIC_ARN:
            msg = {
                "tenant": tenant,
                "case_id": case_id,
                "action": action,
                "status": status,
                "details": safe_json(details),
                "timestamp": now_iso()
            }
            sns.publish(TopicArn=SNS_TOPIC_ARN, Message=json.dumps(msg, ensure_ascii=False), Subject=f"IABS Export: {action} {status}")
    except Exception:
        logger.exception("Falha ao publicar SNS")

# -------------------------
# Interface principal / handler
# -------------------------
def lambda_handler(event: Dict[str, Any], context=None) -> Dict[str, Any]:
    """
    Entrada principal:
    - valida event 2STE
    - chama adapters PJe/SEI (se disponíveis)
    - consolida decisão, grava S3 + DDB, loga, e opcionalmente aciona PrecedentResolver
    """
    logger.info("TOOL_Judicial_Decision_Exporter invoked keys=%s", list(event.keys()))
    # validar
    err = validate_event(event)
    if err:
        logger.error("Evento inválido: %s", err)
        return {"status": "error", "message": err}

    tenant = event["TenantID"]
    case_id = event["CaseID"]
    invoke_precedent = bool(event.get("InvokePrecedentResolver", False))

    # 1) Obter dados dos adapters (PJe, SEI) com tolerância a falhas
    try:
        pje_data = fetch_from_pje(event)
    except Exception as e:
        logger.exception("Erro fetch PJe: %s", e)
        pje_data = {"error": "fetch_failed"}

    try:
        sei_data = fetch_from_sei(event)
    except Exception as e:
        logger.exception("Erro fetch SEI: %s", e)
        sei_data = {"error": "fetch_failed"}

    # 2) Se ambos falharem, criar fallback simulado (para não interromper fluxo)
    if (not pje_data or pje_data.get("error")) and (not sei_data or sei_data.get("error")):
        logger.warning("Adapters PJe e SEI falharam; gerando fallback simulado para %s/%s", tenant, case_id)
        # gerar decisão simulada mínima
        simulated = {
            "DecisionText": event.get("DecisionText", "Decisão consolidada (simulada)"),
            "DecisionDate": event.get("DecisionDate", now_iso()),
            "Judge": event.get("Judge", "Desconhecido"),
            "Court": event.get("Court", "Desconhecido"),
            "Resolution": event.get("Resolution", "Indefinida"),
            "Attachments": event.get("Attachments", [])
        }
        consolidated = consolidate_decision(event, simulated, {})
        audit_log("export", tenant, case_id, "fallback_simulated", {"reason": "adapters_failed"})
    else:
        # 3) Consolidar dados reais / parciais
        consolidated = consolidate_decision(event, pje_data if pje_data and not pje_data.get("error") else {}, sei_data if sei_data and not sei_data.get("error") else {})
        audit_log("export", tenant, case_id, "consolidated", {"pje_ok": bool(pje_data and not pje_data.get("error")), "sei_ok": bool(sei_data and not sei_data.get("error"))})

    # 4) Persistir: S3 + DynamoDB
    s3_key = f"exports/{tenant}/{case_id}/decision_{int(time.time())}.json"
    s3_ok = store_in_s3(OUTPUT_S3_BUCKET, s3_key, consolidated, compress=GZIP_UPLOAD)
    ddb_item = {
        "PK": f"EXPORT#{tenant}#{case_id}",
        "TenantID": tenant,
        "CaseID": case_id,
        "S3Key": s3_key if s3_ok else None,
        "ExportedAt": now_iso(),
        "Consolidated": consolidated
    }
    ddb_ok = write_export_ddb(EXPORT_DDB_TABLE, ddb_item)

    # 5) Opcional: invocar PrecedentResolver para enriquecer (assíncrono)
    precedent_resp = {}
    if invoke_precedent and PRECEDENT_RESOLVER_LAMBDA:
        try:
            precedent_resp = invoke_precedent_resolver(event, consolidated)
            audit_log("precedent_invoke", tenant, case_id, "invoked", {"resp_summary": str(precedent_resp)[:100]})
        except Exception:
            logger.exception("Erro invocando PrecedentResolver")
            audit_log("precedent_invoke", tenant, case_id, "error", {})

    # 6) Resultado final
    status = "ok" if (s3_ok or ddb_ok) else "partial"
    audit_log("export_finalize", tenant, case_id, status, {"s3_ok": s3_ok, "ddb_ok": ddb_ok, "precedent": bool(precedent_resp)})
    result = {
        "status": status,
        "TenantID": tenant,
        "CaseID": case_id,
        "S3Key": s3_key if s3_ok else None,
        "ExportDDBOk": ddb_ok,
        "PrecedentResponse": precedent_resp
    }
    return result

# -------------------------
# Execução local (teste)
# -------------------------
if __name__ == "__main__":
    sample_event = {
        "TenantID": "TJ-SP",
        "CaseID": "CASE-2025-999",
        "ProcessType": "Judicial",
        "CorrelationID": "corr-0001",
        "InvokePrecedentResolver": False,
        "DecisionText": "Sentença (amostra) - O juiz decide ...",
        "DecisionDate": "2025-10-01",
        "Judge": "Dr. Exemplo",
        "Court": "TJ-SP",
        "Resolution": "Procedente"
    }
    print(json.dumps(lambda_handler(sample_event), ensure_ascii=False, indent=2))
