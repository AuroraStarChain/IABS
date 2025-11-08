#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_NeuroSymbolic_v3.py (recebe eventos HITL)
- Expondo endpoint que aceita payloads do HITL (síncrono ou via EventBridge)
- Avalia lógica simbólica + sinais neurais, gera: LogicalConsistencyScore, DetectedConflicts,
  RecommendedActions, NeuroSymbolicSummary, decision_status e inference_path.
- Persiste resultado (S3/Dynamo/QLDB placeholders) e retorna JSON pronto para exibição no HITL UI.
"""

from __future__ import annotations
import os
import json
import time
import uuid
import logging
from typing import Dict, Any, List, Optional

# boto3 opcional
try:
    import boto3
except Exception:
    boto3 = None

# FastAPI
try:
    from fastapi import FastAPI, HTTPException
    FASTAPI_AVAILABLE = True
except Exception:
    FASTAPI_AVAILABLE = False

# Configs
AWS_REGION = os.getenv("AWS_REGION", "sa-east-1")
SIMULATE = os.getenv("SIMULATE", "1") == "1"
S3_BUCKET = os.getenv("S3_BUCKET", "iabs-neurosymbolic-results")
DDB_TABLE = os.getenv("DDB_TABLE", "IABS_NeuroSymbolic")
QLDB_LEDGER = os.getenv("QLDB_LEDGER", None)  # opcional
HITL_CALLBACK_URL = os.getenv("HITL_CALLBACK_URL", "http://localhost:8001/hitl/neuro_callback")
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")

logging.basicConfig()
logger = logging.getLogger("TOOL_NeuroSymbolic_v3")
logger.setLevel(LOG_LEVEL)

# util
def _now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

def _gen_id(prefix: str = "NS") -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"

# aws helpers (simulados se boto3 ausente)
def _put_s3(key: str, content: Dict[str, Any]) -> str:
    if SIMULATE or boto3 is None:
        logger.debug("[SIM] S3 PUT %s", key)
        return f"[SIMULATE]s3://{S3_BUCKET}/{key}"
    s3 = boto3.client("s3", region_name=AWS_REGION)
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=json.dumps(content, ensure_ascii=False).encode("utf-8"))
    return f"s3://{S3_BUCKET}/{key}"

def _put_dynamo(table: str, item: Dict[str, Any]) -> None:
    if SIMULATE or boto3 is None:
        logger.debug("[SIM] Dynamo PUT %s -> %s", table, item.get("inference_id") or item.get("request_id"))
        return
    ddb = boto3.resource("dynamodb", region_name=AWS_REGION)
    ddb.Table(table).put_item(Item=item)

def _write_qldb(record: Dict[str, Any]) -> None:
    if SIMULATE or boto3 is None or not QLDB_LEDGER:
        logger.debug("[SIM] QLDB write (simulado).")
        return
    # stub: implementação real QLDB (StartSession, ExecuteStatement, Commit) deveria estar aqui
    logger.debug("QLDB write requested (ledger=%s).", QLDB_LEDGER)

# ---------- Lógica simbólica / heurísticas ----------

def evaluate_case_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    """
    Entrada (payload vindo do HITL):
      - TenantID, CaseID, DocumentID, ProcessType, S3Key, Classification, Corrections, Confidence, HumanTaskID, Metadata, request_id
    Saída:
      {
        inference_id, logical_score (0..1), detected_conflicts [..], recommended_actions [..],
        summary (string), decision_status, inference_path {...}, evaluation_timestamp
      }
    """
    tenant = payload.get("TenantID")
    case = payload.get("CaseID")
    doc = payload.get("DocumentID")
    proc_type = (payload.get("ProcessType") or "").lower()
    classification = payload.get("Classification")
    corrections = payload.get("Corrections") or {}
    confidence = float(payload.get("Confidence") or 0.0)

    # heurística de score baseada em confidence + presença de correções
    base_score = confidence
    penalty = 0.0
    if corrections:
        penalty += 0.15  # se revisor humano aplicou correções, diminui confiança automática
    # se classificação mudou (ex: corrections incluiu mudança de label), penaliza
    if corrections.get("classification_changed"):
        penalty += 0.2
    logical_score = max(0.0, min(1.0, base_score - penalty))

    # detectar conflitos por heurística textual simples (ex.: palavras-chave conflitantes)
    text_meta = payload.get("Metadata", {}) or {}
    text_content = ""
    if isinstance(text_meta, dict):
        for k in ("ocr_text", "text", "summary", "content"):
            if text_meta.get(k):
                text_content += " " + str(text_meta.get(k))
    text_content = text_content.lower()

    detected_conflicts: List[str] = []
    recommended_actions: List[str] = []

    # regras por domínio
    if "judic" in proc_type or "jud" in proc_type:
        # detectar indícios de recurso / revisão pendente
        if "recurso" in text_content or "apel" in text_content:
            detected_conflicts.append("Possível recurso pendente / incoerência de instância")
            recommended_actions.append("Encaminhar para análise processual e verificar prazos")
    if "admin" in proc_type:
        if "irregularidade" in text_content or "fraude" in text_content:
            detected_conflicts.append("Indício de irregularidade administrativa")
            recommended_actions.append("Solicitar auditoria financeira")
    if "trib" in proc_type or "tribut" in proc_type:
        if "omissão" in text_content or "evasão" in text_content:
            detected_conflicts.append("Indício de omissão de receita / infração fiscal")
            recommended_actions.append("Abrir procedimento de cobrança fiscal")

    # se logical_score baixo, recomendar revisão manual
    decision_status = "auto_approved" if logical_score >= 0.85 else ("requires_review" if logical_score >= 0.7 else "manual_review")
    if detected_conflicts and decision_status == "auto_approved":
        # se há conflitos, forçar revisão
        decision_status = "requires_review"

    # resumo sintético (pode ser substituído por Bedrock/LLM)
    summary = f"Resumo automático: classificação={classification}, confidence={confidence:.2f}, score lógico={logical_score:.2f}"
    if corrections:
        summary += ", revisado por humano."

    inference_id = _gen_id("INF")
    inference_path = {
        "inference_id": inference_id,
        "tenant": tenant,
        "case_id": case,
        "document_id": doc,
        "proc_type": proc_type,
        "base_confidence": confidence,
        "penalty_for_corrections": penalty,
        "logical_score": logical_score,
        "rules_applied": ["heurística_padrao_v1"],
        "detected_conflicts": detected_conflicts,
        "recommended_actions": recommended_actions
    }

    result = {
        "inference_id": inference_id,
        "logical_score": logical_score,
        "detected_conflicts": detected_conflicts,
        "recommended_actions": recommended_actions,
        "summary": summary,
        "decision_status": decision_status,
        "inference_path": inference_path,
        "evaluation_timestamp": _now_iso()
    }
    return result

# ---------- processamento do evento HITL (endpoint) ----------

def process_hitl_event(payload: Dict[str, Any], callback_to_hitl: bool = True, persist: bool = True) -> Dict[str, Any]:
    """
    Processa o evento vindo do HITL:
     - executa evaluate_case_logic()
     - grava resultado em S3/Dynamo/QLDB (opcional)
     - retorna resultado e (opcionalmente) chama callback no HITL UI endpoint
    """
    logger.info("Processando HITL event: Tenant=%s Case=%s Doc=%s", payload.get("TenantID"), payload.get("CaseID"), payload.get("DocumentID"))

    # 1) avaliar lógica simbólica
    analysis = evaluate_case_logic(payload)

    # 2) montar envelope de resultado (padronizado para HITL UI)
    envelope = {
        "request_id": payload.get("request_id") or payload.get("HumanTaskID") or _gen_id("REQ"),
        "TenantID": payload.get("TenantID"),
        "CaseID": payload.get("CaseID"),
        "DocumentID": payload.get("DocumentID"),
        "inference_id": analysis["inference_id"],
        "decision_status": analysis["decision_status"],
        "inference_path": analysis["inference_path"],
        "logical_score": analysis["logical_score"],
        "detected_conflicts": analysis["detected_conflicts"],
        "recommended_actions": analysis["recommended_actions"],
        "NeuroSymbolicSummary": analysis["summary"],
        "evaluation_timestamp": analysis["evaluation_timestamp"]
    }

    # 3) persistência
    if persist:
        # S3
        s3_key = _put_s3(f"{envelope['TenantID']}/{envelope['CaseID'] or 'nocase'}/{envelope['inference_id']}.json", envelope)
        envelope["s3_key"] = s3_key
        # dynamo
        db_item = {"inference_id": envelope["inference_id"], "tenant": envelope["TenantID"], "case_id": envelope["CaseID"], "document_id": envelope["DocumentID"], "decision_status": envelope["decision_status"], "ts": envelope["evaluation_timestamp"]}
        _put_dynamo(DDB_TABLE, db_item)
        # qldb
        _write_qldb({"inference": envelope})

    # 4) callback para HITL UI (se configurado)
    callback_resp = None
    if callback_to_hitl:
        try:
            import requests
            # Chama endpoint HITL para atualização da UI (síncrono)
            resp = requests.post(HITL_CALLBACK_URL, json=envelope, timeout=15)
            callback_resp = {"status_code": resp.status_code, "body": resp.json() if resp.content else {}}
        except Exception as e:
            logger.exception("Falha ao chamar callback HITL: %s", e)
            callback_resp = {"error": str(e)}
        envelope["hitl_callback_response"] = callback_resp

    logger.info("Processamento NeuroSymbolic concluído: inference_id=%s", envelope["inference_id"])
    return envelope

# ---------- FastAPI endpoints (opcional) ----------

if FASTAPI_AVAILABLE:
    app = FastAPI()

    @app.post("/neuro/receive_hitl")
    async def http_receive_hitl(payload: Dict[str, Any]):
        """
        Endpoint para receber payloads do HITL (quando o HITL chama diretamente).
        Retorna o resultado da análise imediatamente (pronto para exibir no UI).
        """
        try:
            resp = process_hitl_event(payload, callback_to_hitl=True, persist=True)
            return resp
        except Exception as e:
            logger.exception("Erro em /neuro/receive_hitl: %s", e)
            raise HTTPException(status_code=500, detail=str(e))

    @app.post("/neuro/process_eventbridge")
    async def http_process_eventbridge(event: Dict[str, Any]):
        """
        Endpoint para ser invocado por uma lambda que recebe EventBridge (caso queira consumir eventos assíncronos).
        Espera campo 'detail' com o payload original.
        """
        detail = event.get("detail") or event
        if isinstance(detail, str):
            try:
                detail = json.loads(detail)
            except Exception:
                detail = {"raw": detail}
        try:
            resp = process_hitl_event(detail, callback_to_hitl=False, persist=True)
            return {"status": "accepted", "inference_id": resp.get("inference_id")}
        except Exception as e:
            logger.exception("Erro em /neuro/process_eventbridge: %s", e)
            raise HTTPException(status_code=500, detail=str(e))

# ---------- Lambda handler (compatível com EventBridge / Step Function) ----------

def lambda_handler(event: Dict[str, Any], context: Optional[Any] = None) -> Dict[str, Any]:
    """
    Handler para invocação via Lambda (EventBridge ou StepFunction).
    - Se event contém 'detail' -> assume EventBridge (chama process_hitl_event)
    - Se event contém payload direto (CaseID/TenantID) -> processa síncrono e retorna envelope
    """
    logger.info("Lambda NeuroSymbolic invoked keys=%s", list(event.keys()))
    payload = event.get("detail") or event.get("payload") or event
    # se for string, tenta parse
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except Exception:
            payload = {"raw": payload}
    return process_hitl_event(payload, callback_to_hitl=False, persist=True)

# ---------- Teste local ----------

if __name__ == "__main__":
    logger.setLevel("DEBUG")
    # exemplo de payload vindo do HITL
    sample = {
        "request_id": "REQ-EX-001",
        "TenantID": "TJ-SP",
        "CaseID": "JUD-2025-0001",
        "DocumentID": "DOC-8899",
        "ProcessType": "Judicial",
        "S3Key": "s3://iabs/tjsp/8899.ver1.json",
        "Classification": "Sentenca",
        "Corrections": {"paragraph_2": "ajuste de fundamento", "classification_changed": False},
        "Confidence": 0.62,
        "HumanTaskID": "HTASK-1234",
        "UserID": "revisor_01",
        "Metadata": {"ocr_text": "O autor pleiteia ...", "other": "dados"},
        "Timestamp": _now_iso()
    }
    out = process_hitl_event(sample, callback_to_hitl=False, persist=False)
    print(json.dumps(out, indent=2, ensure_ascii=False))
    