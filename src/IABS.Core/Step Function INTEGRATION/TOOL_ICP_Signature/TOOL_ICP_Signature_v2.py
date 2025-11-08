 #!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_ICP_Signature_v2.py
Versão aprimorada do TOOL_ICP_Signature para IABS Multitenant SaaS.

Funcionalidades:
- Validação e normalização do evento (mapeia CaseID/CorrelationID -> request_id)
- Idempotência atômica usando DynamoDB (ConditionExpression)
- Registro de auditoria em tabela DynamoDB (opcional)
- Retries com backoff exponencial + jitter
- Envio para DLQ (SQS) após falhas persistentes
- Modo de simulação local (LOCAL_SIMULATE=true)
- Logs estruturados JSON para CloudWatch
"""

from __future__ import annotations
import os
import json
import time
import random
import logging
from datetime import datetime
from typing import Any, Dict, Optional

import boto3
from botocore.exceptions import ClientError, EndpointConnectionError

# ---------------------------
# Configuração / ENV
# ---------------------------
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
LOCAL_SIMULATE = os.getenv("LOCAL_SIMULATE", "false").lower() == "true"

DDB_TABLE = os.getenv("DDB_TABLE", "ToolExecutions")
AUDIT_TABLE = os.getenv("AUDIT_TABLE", "ToolExecutionsAudit")
DLQ_URL = os.getenv("DLQ_URL", "")  # ex.: https://sqs.us-east-1.amazonaws.com/123456789012/DLQ_TOOL_ICP_Signature

MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))
BACKOFF_BASE = float(os.getenv("BACKOFF_BASE", "1.0"))  # base seconds for exponential backoff
MAX_BACKOFF = float(os.getenv("MAX_BACKOFF", "8.0"))    # cap backoff

logger = logging.getLogger("TOOL_ICP_Signature_v2")
logger.setLevel(LOG_LEVEL)

# boto3 clients (omit if simulating)
if not LOCAL_SIMULATE:
    sqs = boto3.client("sqs")
    dynamodb = boto3.resource("dynamodb")
else:
    sqs = None
    dynamodb = None

# ---------------------------
# Utilitários de logging
# ---------------------------
def log_structured(level: str, msg: str, **kwargs):
    payload = {"ts": datetime.utcnow().isoformat(), "level": level, "msg": msg}
    payload.update(kwargs)
    text = json.dumps(payload, ensure_ascii=False)
    if level.lower() == "error":
        logger.error(text)
    elif level.lower() == "warning":
        logger.warning(text)
    elif level.lower() == "info":
        logger.info(text)
    else:
        logger.debug(text)

# ---------------------------
# Validação e Normalização do Evento
# ---------------------------
def validate_event_fields(event: Dict[str, Any]) -> Dict[str, Any]:
    """
    Normaliza e valida o evento.
    Campos mapeados para retorno:
      - request_id (string)  <- RequestId | CorrelationID | CaseID | CaseId
      - document_id (string) <- DocumentID | documentId | document_id
      - tenant_id (string)   <- TenantID | tenant_id (opcional)
      - metadata (dict)      <- Metadata | metadata (opcional)
      - raw_event (dict)     <- evento original
    Lança ValueError se parâmetros mínimos ausentes.
    """
    # possíveis aliases
    request_id = (event.get("RequestId") or event.get("request_id")
                  or event.get("CorrelationID") or event.get("CorrelationId")
                  or event.get("CaseID") or event.get("CaseId"))
    document_id = (event.get("DocumentID") or event.get("documentId") or event.get("document_id"))
    tenant_id = (event.get("TenantID") or event.get("tenant_id") or event.get("tenant"))
    metadata = event.get("Metadata") or event.get("metadata") or {}

    missing = []
    if not request_id:
        missing.append("RequestId/CorrelationID/CaseID")
    if not document_id:
        missing.append("DocumentID")

    if missing:
        raise ValueError(f"Parâmetros obrigatórios ausentes: {', '.join(missing)}")

    normalized = {
        "request_id": str(request_id),
        "document_id": str(document_id),
        "tenant_id": tenant_id or "UNKNOWN",
        "metadata": metadata if isinstance(metadata, dict) else {"raw_metadata": metadata},
        "raw_event": event
    }
    log_structured("info", "Event normalized", request_id=normalized["request_id"], document_id=normalized["document_id"], tenant_id=normalized["tenant_id"])
    return normalized

# ---------------------------
# Idempotência atômica (DynamoDB)
# ---------------------------
def check_and_record_idempotency(request_id: str, ttl_seconds: int = 7 * 24 * 3600) -> bool:
    """
    Tenta criar um item na tabela DDB com ConditionExpression attribute_not_exists(RequestId).
    Se já existir, retorna True (já processado). Se for novo, grava e retorna False.
    Em LOCAL_SIMULATE grava um arquivo em /tmp para simular.
    """
    if LOCAL_SIMULATE:
        flag_file = f"/tmp/icp_signed_{request_id}"
        if os.path.exists(flag_file):
            log_structured("warning", "Idempotency simulated: already processed", request_id=request_id)
            return True
        with open(flag_file, "w") as f:
            f.write(str(time.time()))
        log_structured("info", "Idempotency simulated: recorded", request_id=request_id)
        return False

    table = dynamodb.Table(DDB_TABLE)
    now = int(time.time())
    ttl = now + ttl_seconds
    item = {
        "RequestId": request_id,
        "Status": "IN_PROGRESS",
        "CreatedAt": now,
        "TTL": ttl
    }
    try:
        table.put_item(Item=item, ConditionExpression="attribute_not_exists(RequestId)")
        log_structured("info", "Idempotency recorded (DDB put)", request_id=request_id)
        return False
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code")
        if code == "ConditionalCheckFailedException":
            log_structured("warning", "Request already exists in idempotency table", request_id=request_id)
            return True
        else:
            log_structured("error", "DynamoDB put_item failed", request_id=request_id, error=str(e))
            # Propagar para StepFunction lidar com retries/erro
            raise

# ---------------------------
# Persistência de status de execução (audit)
# ---------------------------
def save_execution_status(request_id: str, status: str, details: Optional[Dict[str, Any]] = None) -> None:
    payload = {
        "RequestId": request_id,
        "Status": status,
        "Details": details or {},
        "Timestamp": int(time.time())
    }
    if LOCAL_SIMULATE:
        log_structured("info", "Simulated save_execution_status", payload=payload)
        return

    try:
        table = dynamodb.Table(DDB_TABLE)
        # Atualiza o item com status final (overwrites)
        table.put_item(Item=payload)
        log_structured("info", "Execution status saved", request_id=request_id, status=status)
    except ClientError as e:
        log_structured("error", "Failed to save execution status", request_id=request_id, error=str(e))

def record_audit_log(request_id: str, document_id: str, tenant_id: str, status: str, details: Optional[Dict[str, Any]] = None) -> None:
    item = {
        "RequestId": request_id,
        "DocumentId": document_id,
        "TenantId": tenant_id,
        "Status": status,
        "Details": details or {},
        "Timestamp": int(time.time())
    }
    if LOCAL_SIMULATE:
        log_structured("info", "Simulated audit log", audit=item)
        return

    try:
        table = dynamodb.Table(AUDIT_TABLE)
        table.put_item(Item=item)
        log_structured("info", "Audit log recorded", request_id=request_id, document_id=document_id, status=status)
    except ClientError as e:
        log_structured("error", "Failed to write audit log", request_id=request_id, error=str(e))

# ---------------------------
# DLQ (SQS)
# ---------------------------
def send_to_dlq(request_id: str, error_message: str, event: Dict[str, Any]) -> None:
    message = {
        "RequestId": request_id,
        "Error": error_message,
        "Event": event,
        "Timestamp": int(time.time())
    }
    if LOCAL_SIMULATE:
        log_structured("warning", "Simulated send to DLQ", message=message)
        return
    if not DLQ_URL:
        log_structured("error", "DLQ_URL not configured; cannot send to DLQ", request_id=request_id)
        return
    try:
        sqs.send_message(QueueUrl=DLQ_URL, MessageBody=json.dumps(message, ensure_ascii=False))
        log_structured("info", "Message sent to DLQ", request_id=request_id)
    except ClientError as e:
        log_structured("error", "Failed to send message to DLQ", request_id=request_id, error=str(e))

# ---------------------------
# Simulação / Implementação da Assinatura ICP
# ---------------------------
def simulate_icp_signature(document_id: str, metadata: Dict[str, Any]) -> Dict[str, Any]:
    """
    Função modular que simula a assinatura ICP-Brasil.
    Em produção, substituir por integração com HSM / serviço de assinatura.
    Retorna dict com 'signed_text' e 'signature_metadata'.
    """
    # Simular algum custo de processamento
    time.sleep(0.2)
    signed_text = f"Documento {document_id} assinado digitalmente conforme ICP-Brasil - {int(time.time())}"
    sig_meta = {
        "algorithm": "ICP-BRAZIL-SIM",
        "timestamp": datetime.utcnow().isoformat(),
        "metadata_in": metadata
    }
    return {"signed_text": signed_text, "signature_metadata": sig_meta}

# ---------------------------
# Ingest / output para pipeline
# ---------------------------
def ingest_tool_output(tool_name: str, document_id: str, signed_text: str, signature_metadata: Dict[str, Any]) -> Dict[str, Any]:
    out = {
        "tool_name": tool_name,
        "document_id": document_id,
        "signed_text": signed_text,
        "signature_metadata": signature_metadata,
        "ingested_at": datetime.utcnow().isoformat()
    }
    # No modo real, integrar com pipeline (ex.: enviar para S3, API ou DynamoDB)
    log_structured("info", "Tool output ingested", document_id=document_id, tool=tool_name)
    return out

# ---------------------------
# Handler principal
# ---------------------------
def lambda_handler(event: Dict[str, Any], context=None) -> Dict[str, Any]:
    """
    Handler para Lambda. Retorna estrutura com status OK/ERRO e payload.
    """
    try:
        normalized = validate_event_fields(event)
    except ValueError as ve:
        log_structured("error", "Validation error", error=str(ve), event=event)
        return {"status": "ERRO", "message": str(ve)}

    request_id = normalized["request_id"]
    document_id = normalized["document_id"]
    tenant_id = normalized["tenant_id"]
    metadata = normalized["metadata"]

    # 1) Idempotência: checar e marcar IN_PROGRESS atomically
    try:
        already = check_and_record_idempotency(request_id)
    except Exception as e:
        log_structured("error", "Idempotency check failed", request_id=request_id, error=str(e))
        # registrar audit e retornar erro para Step Function decidir retry
        record_audit_log(request_id, document_id, tenant_id, "ERROR_IDEMPOTENCY", {"error": str(e)})
        return {"status": "ERRO", "message": "Erro interno ao verificar idempotência", "error": str(e)}

    if already:
        # Já processado: buscar status salvo (opcional) e retornar SKIPPED
        log_structured("warning", "Request already processed (skipped)", request_id=request_id)
        record_audit_log(request_id, document_id, tenant_id, "SKIPPED_ALREADY_PROCESSED", {})
        return {"status": "OK", "message": "Request já processado anteriormente", "request_id": request_id}

    # 2) Tentativas de assinatura com backoff
    attempt = 0
    last_exception = None
    while attempt < MAX_RETRIES:
        attempt += 1
        try:
            log_structured("info", "Attempting signature", request_id=request_id, attempt=attempt)
            if LOCAL_SIMULATE:
                result = simulate_icp_signature(document_id, metadata)
            else:
                # Aqui ficaria a integração real com HSM / ICP module
                result = simulate_icp_signature(document_id, metadata)  # placeholder ainda
            # 3) Sucesso: persistir status e audit
            save_execution_status(request_id, "SUCCESS", {"document_id": document_id})
            record_audit_log(request_id, document_id, tenant_id, "SUCCESS", {"attempt": attempt})
            out = ingest_tool_output("TOOL_ICP_Signature", document_id, result["signed_text"], result["signature_metadata"])
            log_structured("info", "Signature succeeded", request_id=request_id)
            return {"status": "OK", "request_id": request_id, "result": out}

        except (ClientError, EndpointConnectionError) as e:
            last_exception = e
            log_structured("warning", "AWS client error during signature attempt", request_id=request_id, attempt=attempt, error=str(e))
        except Exception as e:
            last_exception = e
            log_structured("warning", "Error during signature attempt", request_id=request_id, attempt=attempt, error=str(e))

        # backoff exponential + jitter
        backoff = min(MAX_BACKOFF, BACKOFF_BASE * (2 ** (attempt - 1)))
        jitter = random.uniform(0, 0.2 * backoff)
        sleep_time = backoff + jitter
        log_structured("info", "Backing off before next attempt", request_id=request_id, attempt=attempt, sleep_seconds=round(sleep_time, 3))
        time.sleep(sleep_time)

    # Se aqui, todas tentativas falharam
    err_msg = f"Assinatura falhou após {MAX_RETRIES} tentativas: {str(last_exception)}"
    log_structured("error", "Signature failed", request_id=request_id, error=err_msg)
    # Persistir status de falha
    try:
        save_execution_status(request_id, "FAILED", {"error": err_msg})
    except Exception:
        log_structured("error", "Failed to save failure status to DDB", request_id=request_id)
    # Audit + DLQ
    record_audit_log(request_id, document_id, tenant_id, "FAILED", {"error": err_msg})
    send_to_dlq(request_id, err_msg, normalized["raw_event"])
    return {"status": "ERRO", "request_id": request_id, "message": err_msg}

# ---------------------------
# Execução local / teste
# ---------------------------
if __name__ == "__main__":
    # Ativar simulação local forçando a ENV, ou exportar LOCAL_SIMULATE=true externamente
    os.environ["LOCAL_SIMULATE"] = "true"
    LOCAL_SIMULATE = True

    sample_events = [
        {
            "CaseID": "JUD-0001",
            "TenantID": "TJ-SP",
            "DocumentID": "DOC_JUD_1001",
            "CorrelationID": "corr-j-1001",
            "Metadata": {"hash": "sha256:abc123", "autor": "Juiz Fulano"}
        },
        {
            "CaseID": "ADM-2001",
            "TenantID": "SEFAZ-SP",
            "DocumentID": "MEMO_2025_01",
            "CorrelationID": "corr-a-2001",
            "Metadata": {"hash": "sha256:def456", "responsavel": "Carlos"}
        },
        {
            "CaseID": "TRB-3001",
            "TenantID": "Receita-SP",
            "DocumentID": "AUTO_998877",
            "CorrelationID": "corr-t-3001",
            "Metadata": {"hash": "sha256:zzz999", "valor": "R$ 5.400,50"}
        }
    ]

    for ev in sample_events:
        print("=" * 80)
        print("Evento de teste:", ev["CaseID"])
        resp = lambda_handler(ev)
        print("Resposta:")
        print(json.dumps(resp, indent=2, ensure_ascii=False))
logger.error(f"[DLQ] Mensagem enviada para DLQ: {message}")
    except Exception as e:  