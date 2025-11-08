#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_HITL_v2.py (versão integrada)
- Recebe revisão humana (A2I ou UI), grava versão em S3/Dynamo (ou simula),
  e notifica o TOOL_NeuroSymbolic_v3.py via HTTP (callback) ou EventBridge.
- Também expõe endpoint para receber callbacks de resultado do NeuroSymbolic.
- Modo SIMULATE permite teste local sem boto3.
"""

from __future__ import annotations
import os
import json
import time
import uuid
import logging
from typing import Dict, Any, Optional

# boto3 opcional
try:
    import boto3
except Exception:
    boto3 = None

# FastAPI (opcional)
try:
    from fastapi import FastAPI, HTTPException
    FASTAPI_AVAILABLE = True
except Exception:
    FASTAPI_AVAILABLE = False

# Configs
AWS_REGION = os.getenv("AWS_REGION", "sa-east-1")
SIMULATE = os.getenv("SIMULATE", "1") == "1"
S3_BUCKET = os.getenv("S3_BUCKET", "iabs-hitl-versions")
DDB_AUDIT_TABLE = os.getenv("DDB_AUDIT_TABLE", "IABS_HITL_Audit")
NEUROSYMBOLIC_ENDPOINT = os.getenv("NEUROSYMBOLIC_ENDPOINT", "http://localhost:8000/neuro/receive_hitl")  # endpoint do NeuroSymbolic
EVENTBRIDGE_BUS = os.getenv("EVENTBRIDGE_BUS", "default")
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")

logging.basicConfig()
logger = logging.getLogger("TOOL_HITL_v2")
logger.setLevel(LOG_LEVEL)

# util
def _now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

def _gen_id(prefix: str = "HITL") -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"

# AWS helpers (simulados se boto3 não disponível)
def _put_s3(key: str, content: Dict[str, Any]) -> str:
    """Armazena JSON em S3 e retorna s3_key (simulado se necessário)."""
    if SIMULATE or boto3 is None:
        logger.debug("[SIM] S3 PUT %s", key)
        return f"[SIMULATE]s3://{S3_BUCKET}/{key}"
    s3 = boto3.client("s3", region_name=AWS_REGION)
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=json.dumps(content, ensure_ascii=False).encode("utf-8"))
    return f"s3://{S3_BUCKET}/{key}"

def _put_dynamo(table: str, item: Dict[str, Any]) -> None:
    """Escreve item em DynamoDB (ou simula)."""
    if SIMULATE or boto3 is None:
        logger.debug("[SIM] Dynamo PUT %s -> %s", table, item.get("audit_id"))
        return
    ddb = boto3.resource("dynamodb", region_name=AWS_REGION)
    ddb.Table(table).put_item(Item=item)

def _publish_eventbridge(detail_type: str, detail: Dict[str, Any]) -> None:
    """Publica evento no EventBridge (ou simula)."""
    event = {
        "Source": "iabs.hitl",
        "DetailType": detail_type,
        "Detail": json.dumps(detail, ensure_ascii=False),
        "EventBusName": EVENTBRIDGE_BUS
    }
    if SIMULATE or boto3 is None:
        logger.debug("[SIM] EventBridge put_events: %s", event)
        return
    client = boto3.client("events", region_name=AWS_REGION)
    client.put_events(Entries=[event])

# ---------- Funções principais ----------

def process_hitl_completion(payload: Dict[str, Any], notify_neurosymbolic: bool = True, use_eventbridge: bool = False) -> Dict[str, Any]:
    """
    Recebe payload de finalização humana e:
     - grava versão consolidada no S3 (store_to_s3_versioned)
     - grava auditoria no DynamoDB (ou simula)
     - notifica o NeuroSymbolic via HTTP POST (ou EventBridge)
    Espera payload com padrão (ex. StepFunction 2STE):
      {
        "TenantID","CaseID","DocumentID","ProcessType","S3Key","Metadata",
        "Classification","Corrections","Confidence","HumanTaskID","UserID","Timestamp", ...
      }
    Retorna dict com status, s3_key, audit_id e (quando aplicável) resposta do NeuroSymbolic.
    """
    # normaliza campos mínimos
    tenant = payload.get("TenantID") or payload.get("tenant") or "UNKNOWN"
    case = payload.get("CaseID")
    document = payload.get("DocumentID")
    request_id = payload.get("request_id") or _gen_id("REQ")
    ts = payload.get("Timestamp") or _now_iso()

    # preparar versão consolidada (para S3)
    consolidated = {
        "request_id": request_id,
        "tenant": tenant,
        "case_id": case,
        "document_id": document,
        "process_type": payload.get("ProcessType"),
        "classification": payload.get("Classification"),
        "corrections": payload.get("Corrections"),
        "confidence": payload.get("Confidence"),
        "human_task_id": payload.get("HumanTaskID"),
        "user_id": payload.get("UserID"),
        "metadata": payload.get("Metadata"),
        "original_s3": payload.get("S3Key"),
        "timestamp": ts,
        "hitl_complete_at": _now_iso()
    }

    # grava em S3
    s3_key = _put_s3(f"{tenant}/{case or 'nocase'}/{_gen_id('ver')}.json", consolidated)
    consolidated["s3_version_key"] = s3_key

    # grava auditoria no DynamoDB
    audit_record = {
        "audit_id": _gen_id("AUD"),
        "tenant": tenant,
        "case_id": case,
        "document_id": document,
        "action": "HITL_COMPLETE",
        "actor": payload.get("UserID", "human"),
        "timestamp": _now_iso(),
        "s3_key": s3_key,
        "details": {
            "classification": payload.get("Classification"),
            "confidence": payload.get("Confidence"),
            "human_task_id": payload.get("HumanTaskID")
        }
    }
    _put_dynamo(DDB_AUDIT_TABLE, audit_record)

    # Notificação ao NeuroSymbolic
    neurosymbolic_result = None
    if notify_neurosymbolic:
        # montar event/payload padronizado consumido pelo NeuroSymbolic_v3
        neu_payload = {
            "request_id": request_id,
            "TenantID": tenant,
            "CaseID": case,
            "DocumentID": document,
            "ProcessType": payload.get("ProcessType"),
            "S3Key": s3_key,
            "Classification": payload.get("Classification"),
            "Corrections": payload.get("Corrections"),
            "Confidence": payload.get("Confidence"),
            "HumanTaskID": payload.get("HumanTaskID"),
            "UserID": payload.get("UserID"),
            "Metadata": payload.get("Metadata"),
            "Timestamp": _now_iso()
        }
        if use_eventbridge:
            # publica evento no EventBridge para consumo assíncrono
            _publish_eventbridge("HITL_COMPLETED", neu_payload)
            neurosymbolic_result = {"status": "published_eventbridge"}
        else:
            # chamada HTTP síncrona ao NeuroSymbolic endpoint
            try:
                import requests
                resp = requests.post(NEUROSYMBOLIC_ENDPOINT, json=neu_payload, timeout=30)
                neurosymbolic_result = {"status_code": resp.status_code, "body": resp.json() if resp.content else {}}
            except Exception as e:
                logger.exception("Falha ao notificar NeuroSymbolic via HTTP: %s", e)
                neurosymbolic_result = {"error": str(e)}

    # montar retorno
    response = {
        "status": "processed",
        "s3_key": s3_key,
        "audit_id": audit_record["audit_id"],
        "neurosymbolic": neurosymbolic_result
    }
    logger.info("HITL process completed: %s", response)
    return response

# ---------- Endpoint de callback (NeuroSymbolic pode chamar este endpoint para devolver resultados) ----------

def handle_neurosymbolic_callback(payload: Dict[str, Any]) -> Dict[str, Any]:
    """
    Recebe resultado do NeuroSymbolic e armazena/atualiza o registro HITL para exibição na UI.
    Esperado payload (exemplo):
    {
       "request_id","TenantID","CaseID","DocumentID","inference_id","decision_status",
       "inference_path": {...}, "evaluation_timestamp", "logical_score", "detected_conflicts", ...
    }
    """
    tenant = payload.get("TenantID") or "UNKNOWN"
    case = payload.get("CaseID")
    # grava auditoria / atualização
    update_record = {
        "update_id": _gen_id("UPD"),
        "tenant": tenant,
        "case_id": case,
        "document_id": payload.get("DocumentID"),
        "inference_id": payload.get("inference_id"),
        "decision_status": payload.get("decision_status"),
        "inference_path": payload.get("inference_path"),
        "logical_score": payload.get("logical_score") or payload.get("inference_path",{}).get("logical_score"),
        "detected_conflicts": payload.get("detected_conflicts", []),
        "evaluation_timestamp": payload.get("evaluation_timestamp") or _now_iso()
    }
    # grava em Dynamo/S3
    _put_dynamo(DDB_AUDIT_TABLE, {"audit_id": update_record["update_id"], **update_record})
    _put_s3(f"{tenant}/{case or 'nocase'}/neurosymbolic_{update_record['update_id']}.json", update_record)
    logger.info("NeuroSymbolic callback processed: %s", update_record["update_id"])
    return {"status": "ok", "update_id": update_record["update_id"]}

# ---------- FastAPI endpoints (opcional) ----------

if FASTAPI_AVAILABLE:
    app = FastAPI()

    @app.post("/hitl/complete")
    async def http_hitl_complete(payload: Dict[str, Any]):
        """Endpoint que o front-end ou StepFunction chama quando a revisão humana termina."""
        try:
            resp = process_hitl_completion(payload, notify_neurosymbolic=True, use_eventbridge=False)
            return resp
        except Exception as e:
            logger.exception("Erro em /hitl/complete: %s", e)
            raise HTTPException(status_code=500, detail=str(e))

    @app.post("/hitl/neuro_callback")
    async def http_neuro_callback(payload: Dict[str, Any]):
        """Endpoint para receber retorno do NeuroSymbolic (callback)."""
        try:
            resp = handle_neurosymbolic_callback(payload)
            return resp
        except Exception as e:
            logger.exception("Erro em /hitl/neuro_callback: %s", e)
            raise HTTPException(status_code=500, detail=str(e))

# ---------- Lambda handler (compatível com StepFunction) ----------

def lambda_handler(event: Dict[str, Any], context: Optional[Any] = None) -> Dict[str, Any]:
    """
    Handler compatível com Step Functions. Aceita payload direto ou {'payload': {...}}.
    """
    payload = event.get("payload") or event
    # se for evento de finalização HITL
    if payload.get("action") == "hitl_complete" or payload.get("HumanTaskID") or payload.get("CaseID"):
        return process_hitl_completion(payload, notify_neurosymbolic=True, use_eventbridge=False)
    # se for callback vindo do NeuroSymbolic
    if payload.get("action") == "neuro_callback" or payload.get("inference_id"):
        return handle_neurosymbolic_callback(payload)
    return {"status": "noop", "message": "No recognizable HITL action in payload."}

# ---------- Teste local ----------

if __name__ == "__main__":
    # exemplo de payload HITL
    sample = {
        "TenantID": "TJ-SP",
        "CaseID": "JUD-2025-0001",
        "DocumentID": "DOC-8899",
        "ProcessType": "Judicial",
        "S3Key": "s3://iabs/tjsp/8899.pdf",
        "Classification": "Sentenca",
        "Corrections": {"paragraph_3": "ajuste de fundamentacao"},
        "Confidence": 0.65,
        "HumanTaskID": "HTASK-1234",
        "UserID": "revisor_01",
        "Metadata": {"hash": "sha256-xyz"},
        "Timestamp": _now_iso()
    }
    print(json.dumps(process_hitl_completion(sample, notify_neurosymbolic=False), indent=2, ensure_ascii=False))

    # exemplo de callback NeuroSymbolic
    neuro_sample =  
    {
        "TenantID": "TJ-SP",
        "CaseID": "JUD-2025-0001",
        "DocumentID": "DOC-8899",
        "inference_id": "INF-5678",
        "decision_status": "APPROVED",
        "inference_path": {"steps": ["check1", "check2"], "logical_score": 0.9},
        "evaluation_timestamp": _now_iso(),
        "detected_conflicts": []
    }   