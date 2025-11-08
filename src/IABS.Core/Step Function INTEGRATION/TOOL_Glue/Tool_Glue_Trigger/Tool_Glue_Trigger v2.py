#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Tool_Glue_Trigger_v2.py
Orquestrador para iniciar AWS Glue Jobs a partir de eventos IABS (Step Functions TOOLS / INTEGRATION_EXTERNA).

- Valida e normaliza o evento (conforme Parâmetros de saída para Event 2STE.txt).
- Constrói argumentos do Glue Job de forma padronizada.
- Dispara glue.start_job_run e retorna JobRunId.
- Registra auditoria em DynamoDB (opcional) e trata erros comuns do Glue.
- Modo de simulação local para testes (LOCAL_SIMULATE=true).

Handler: lambda_handler(event, context)
"""
from __future__ import annotations
import os
import json
import time
import logging
from typing import Any, Dict, Optional

import boto3
from botocore.exceptions import ClientError

# -------------------------
# Config / ENV
# -------------------------
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
LOCAL_SIMULATE = os.getenv("LOCAL_SIMULATE", "false").lower() == "true"

GLUE_JOB_NAME = os.getenv("GLUE_JOB_NAME", "SIAFI_ETL_JOB")
GLUE_AUDIT_TABLE = os.getenv("GLUE_AUDIT_TABLE", "GlueAudit")
DEFAULT_OUTPUT_FORMAT = os.getenv("DEFAULT_OUTPUT_FORMAT", "parquet")

# boto3 clients (only if not simulating)
if not LOCAL_SIMULATE:
    glue = boto3.client("glue")
    ddb = boto3.client("dynamodb")
else:
    glue = None
    ddb = None

logger = logging.getLogger("Tool_Glue_Trigger_v2")
logger.setLevel(LOG_LEVEL)


# -------------------------
# Utilities
# -------------------------
def _stable_json(obj: Any) -> str:
    try:
        return json.dumps(obj, ensure_ascii=False, sort_keys=True, default=str)
    except Exception:
        return str(obj)


def _now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


# -------------------------
# Validation & Normalization
# -------------------------
def _validate_event_fields(event: Dict[str, Any]) -> Dict[str, Any]:
    """
    Normalize and validate event according to Parâmetros 2STE.
    Returns normalized dict with keys:
      - case_id, tenant_id, user_id, process_type, sub_type,
        document_id, s3_key, metadata, workflow_arn, config_source, version,
        correlation_id, timestamp, agent_trace
    Raises ValueError if required fields missing or malformed.
    """
    if not isinstance(event, dict):
        raise ValueError("Event must be a JSON object/dict")

    case_id = event.get("CaseID") or event.get("caseId") or event.get("CaseId")
    tenant_id = event.get("TenantID") or event.get("tenant_id") or event.get("tenant")
    user_id = event.get("UserID") or event.get("userId")
    process_type = event.get("ProcessType")
    sub_type = event.get("SubType")
    document_id = event.get("DocumentID") or event.get("documentId")
    s3_key = event.get("S3Key") or event.get("s3_key") or event.get("S3_PATH") or event.get("SOURCE_S3_PATH")
    metadata = event.get("Metadata") or event.get("metadata") or {}
    workflow_arn = event.get("WorkflowARN") or event.get("workflowArn")
    config_source = event.get("ConfigSource") or event.get("configSource")
    version = event.get("Version") or event.get("version")
    correlation_id = event.get("CorrelationID") or event.get("correlationId") or case_id
    timestamp = event.get("Timestamp") or _now_iso()
    agent_trace = event.get("AgentTrace") or event.get("agentTrace") or ""

    # Minimal requirements for triggering a Glue Job: SOURCE (S3Key) and DEST (DEST_S3_PATH or DEST_S3)
    # Glue trigger in this module expects the target destination path in the event or uses a default.
    dest_s3 = event.get("DEST_S3_PATH") or event.get("DEST_S3") or event.get("DEST")

    # Basic validation
    missing = []
    if not tenant_id:
        missing.append("TenantID")
    if not correlation_id and not case_id:
        missing.append("CorrelationID or CaseID")
    if not s3_key:
        missing.append("S3Key (SOURCE_S3_PATH)")
    if not dest_s3:
        # not strictly mandatory for some flows, but most Glue jobs require destination - mark as warning via defaulting
        dest_s3 = event.get("DEST_S3_PATH") or event.get("DEST_S3") or f"s3://iabs-datalake-processado/{tenant_id}/"
    if missing:
        raise ValueError(f"Missing required fields: {', '.join(missing)}")

    normalized = {
        "case_id": case_id,
        "tenant_id": tenant_id,
        "user_id": user_id,
        "process_type": process_type,
        "sub_type": sub_type,
        "document_id": document_id,
        "s3_key": s3_key,
        "dest_s3": dest_s3,
        "metadata": metadata,
        "workflow_arn": workflow_arn,
        "config_source": config_source,
        "version": version,
        "correlation_id": correlation_id,
        "timestamp": timestamp,
        "agent_trace": agent_trace,
        "raw_event": event,
    }
    logger.debug("Event normalized: %s", _stable_json(normalized))
    return normalized


# -------------------------
# Build Glue arguments
# -------------------------
def _build_glue_args(normalized: Dict[str, Any]) -> Dict[str, str]:
    """
    Build Glue job arguments as dict of '--KEY': 'value'.
    Always include SOURCE_S3_PATH and DEST_S3_PATH.
    Add optional arguments if present in normalized metadata.
    """
    args: Dict[str, str] = {}
    args["--JOB_NAME"] = GLUE_JOB_NAME
    args["--SOURCE_S3_PATH"] = normalized["s3_key"]
    args["--DEST_S3_PATH"] = normalized["dest_s3"]
    # Standard optional parameters
    args["--OUTPUT_FORMAT"] = normalized["raw_event"].get("OUTPUT_FORMAT") or normalized["raw_event"].get("OUTPUT_FORMAT") or normalized["raw_event"].get("output_format") or normalized.get("raw_event", {}).get("OUTPUT_FORMAT") or os.getenv("DEFAULT_OUTPUT_FORMAT", DEFAULT_OUTPUT_FORMAT)
    if normalized.get("metadata"):
        # pass metadata as JSON string if present
        args["--METADATA"] = json.dumps(normalized["metadata"], ensure_ascii=False)
    if normalized.get("process_type"):
        args["--PROCESS_TYPE"] = normalized["process_type"]
    if normalized.get("sub_type"):
        args["--SUB_TYPE"] = normalized["sub_type"]
    if normalized.get("document_id"):
        args["--DOCUMENT_ID"] = str(normalized["document_id"])
    if normalized.get("tenant_id"):
        args["--TENANT_ID"] = str(normalized["tenant_id"])
    # include correlation/time for traceability
    args["--CORRELATION_ID"] = str(normalized["correlation_id"])
    args["--EVENT_TIMESTAMP"] = str(normalized["timestamp"])
    # include workflow/version info if present
    if normalized.get("workflow_arn"):
        args["--WORKFLOW_ARN"] = normalized["workflow_arn"]
    if normalized.get("version"):
        args["--WORKFLOW_VERSION"] = str(normalized["version"])
    return args


# -------------------------
# Audit log (DynamoDB)
# -------------------------
def _audit_log(normalized: Dict[str, Any], job_run_id: Optional[str], status: str, message: str = "") -> None:
    """
    Writes an audit record to GLUE_AUDIT_TABLE (DynamoDB).
    Non-blocking: failures are logged but do not raise.
    """
    item = {
        "request_id": {"S": str(normalized.get("correlation_id"))},
        "tenant_id": {"S": str(normalized.get("tenant_id"))},
        "case_id": {"S": str(normalized.get("case_id") or "")},
        "job_run_id": {"S": str(job_run_id or "")},
        "status": {"S": status},
        "message": {"S": str(message)},
        "timestamp": {"S": _now_iso()},
    }
    if LOCAL_SIMULATE:
        logger.info("[AUDIT_SIM] %s", json.dumps(item, ensure_ascii=False))
        return
    try:
        ddb.put_item(TableName=GLUE_AUDIT_TABLE, Item=item)
    except ClientError as e:
        logger.exception("Failed to write audit record: %s", e)


# -------------------------
# Glue error handler
# -------------------------
def _handle_client_error(exc: Exception) -> Dict[str, Any]:
    """
    Normalize ClientError or generic exception into structured dict
    for Step Function response.
    """
    if isinstance(exc, ClientError):
        code = exc.response.get("Error", {}).get("Code")
        msg = exc.response.get("Error", {}).get("Message", str(exc))
        return {"code": code, "message": msg}
    return {"code": "UnknownError", "message": str(exc)}


# -------------------------
# Lambda handler
# -------------------------
def lambda_handler(event: Dict[str, Any], context=None) -> Dict[str, Any]:
    """
    Entrypoint: validates event, builds glue args, starts job, audits and returns structured response.
    """
    try:
        normalized = _validate_event_fields(event)
    except ValueError as ve:
        logger.error("Validation error: %s", ve)
        return {"status": "ERRO", "message": f"Validation error: {ve}"}

    # Build arguments
    glue_args = _build_glue_args(normalized)
    logger.info("Starting Glue job %s with args: %s", GLUE_JOB_NAME, json.dumps(glue_args, ensure_ascii=False))

    # If local simulation, simulate a JobRunId
    if LOCAL_SIMULATE:
        simulated_job_run_id = f"SIMULATED-{int(time.time())}"
        _audit_log(normalized, simulated_job_run_id, "STARTED", "Simulated start (LOCAL_SIMULATE=true)")
        return {
            "status": "OK",
            "message": "Glue job simulated (LOCAL_SIMULATE=true)",
            "JobName": GLUE_JOB_NAME,
            "JobRunId": simulated_job_run_id,
            "arguments": glue_args
        }

    # Call Glue: start_job_run
    try:
        response = glue.start_job_run(JobName=GLUE_JOB_NAME, Arguments=glue_args)
        job_run_id = response.get("JobRunId")
        # audit success start
        _audit_log(normalized, job_run_id, "STARTED", "Glue job started")
        logger.info("Glue job started: JobRunId=%s", job_run_id)
        return {
            "status": "OK",
            "message": "Glue job iniciado.",
            "JobName": GLUE_JOB_NAME,
            "JobRunId": job_run_id,
            "arguments": glue_args
        }
    except Exception as exc:
        err = _handle_client_error(exc)
        logger.exception("Failed to start glue job: %s", err)
        # audit error
        _audit_log(normalized, None, "ERROR", json.dumps(err, ensure_ascii=False))
        # Return structured error so Step Functions can Catch/Retry/Branch
        return {
            "status": "ERRO",
            "message": "Failed to start Glue job",
            "error": err
        }


# -------------------------
# Local test harness
# -------------------------
if __name__ == "__main__":
    os.environ["LOCAL_SIMULATE"] = "true"
    LOCAL_SIMULATE = True

    sample_judicial = {
        "CaseID": "JUD-2025-001",
        "TenantID": "TJ-SP",
        "ProcessType": "Judicial",
        "SubType": "Sentença",
        "DocumentID": "DOC_J001",
        "S3Key": "s3://iabs-datalake-bruto/tjsp/sentencas/2025/10/*.csv",
        "DEST_S3_PATH": "s3://iabs-datalake-processado/tjsp/",
        "CorrelationID": "corr-jud-001",
        "Timestamp": "2025-10-18T18:00:00Z"
    }

    sample_admin = {
        "CaseID": "ADM-2025-02",
        "TenantID": "SEFAZ-SP",
        "ProcessType": "Administrativo",
        "SubType": "Relatório Financeiro",
        "S3Key": "s3://iabs-datalake-bruto/sefaz/relatorios/2025/10/*.csv",
        "DEST_S3_PATH": "s3://iabs-datalake-processado/sefaz/",
        "CorrelationID": "corr-adm-002",
        "Timestamp": "2025-10-18T18:10:00Z"
    }

    sample_tributary = {
        "CaseID": "TRB-998877",
        "TenantID": "Receita-SP",
        "ProcessType": "Tributário",
        "SubType": "Auto de Infração",
        "S3Key": "s3://iabs-datalake-bruto/receita/autos/2025/10/*.csv",
        "DEST_S3_PATH": "s3://iabs-datalake-processado/receita/",
        "CorrelationID": "corr-trb-9988",
        "Timestamp": "2025-10-18T18:15:00Z"
    }

    for ev in (sample_judicial, sample_admin, sample_tributary):
        print("=" * 80)
        print("Input:")
        print(json.dumps(ev, indent=2, ensure_ascii=False))
        out = lambda_handler(ev)
        print("Output:")
        print(json.dumps(out, indent=2, ensure_ascii=False))
"""    logger.info("Recebido evento: %s", _stable_json(event))   
    # Valida e normaliza o evento
    try:
        normalized = _validate_event_fields(event)
    except ValueError as ve:
        logger.error("Erro de validação: %s", ve)
        return {"status": "ERRO", "message": f"Erro de validação: {ve}"}                        
    # Deriva chave de idempotência
    id_key = _derive_idempotency_key(normalized)
    logger.debug("Idempotency key: %s", id_key)
    # Verifica idempotência

    if IDEMPOTENCY_ENABLED:

        existing = _idempotency_get(id_key)
        if existing:
            logger.info("Evento já processado (idempotência): %s", id_key)
            return {
                "status": "OK",
                "message": "Evento já processado (idempotência)",
                "sqsMessageId": existing.get("messageId", {}).get("S", ""),
                "payloadHash": existing.get("payloadHash", {}).get("S", ""),
            }       
