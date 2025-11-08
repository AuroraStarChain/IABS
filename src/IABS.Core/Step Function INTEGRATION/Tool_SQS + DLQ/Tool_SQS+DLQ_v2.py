#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Tool_SQS+DLQ_v2.py
IABS Multitenant SaaS – Orquestrador de envio de eventos para DLQ FIFO com idempotência, auditoria e retry.

Função principal:
  lambda_handler(event, context)

Autor: Aurora StarChain – Projeto IABS
Data: 2025-10-18
"""

import os
import json
import time
import random
import logging
import hashlib
from datetime import datetime
from typing import Dict, Any, Optional

import boto3
from botocore.exceptions import ClientError, EndpointConnectionError

# ===========================
# CONFIGURAÇÃO
# ===========================
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
LOCAL_SIMULATE = os.getenv("LOCAL_SIMULATE", "false").lower() == "true"

DLQ_URL = os.getenv("DLQ_URL", "")
DDB_IDEMPOTENCY = os.getenv("DDB_IDEMPOTENCY", "IntegracaoIdempotencia")
DDB_AUDIT = os.getenv("DDB_AUDIT", "IntegracaoAudit")

MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))
BACKOFF_BASE = float(os.getenv("BACKOFF_BASE", "0.5"))
MAX_BACKOFF = float(os.getenv("MAX_BACKOFF", "5.0"))
TTL_SECONDS = int(os.getenv("TTL_SECONDS", str(24 * 3600)))

if not LOCAL_SIMULATE:
    sqs = boto3.client("sqs")
    ddb = boto3.client("dynamodb")
else:
    sqs = None
    ddb = None

logger = logging.getLogger("Tool_SQS+DLQ_v2")
logger.setLevel(LOG_LEVEL)


# ===========================
# FUNÇÕES AUXILIARES
# ===========================
def _stable_json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def _derive_idempotency_key(event: Dict[str, Any]) -> str:
    if event.get("idempotencyKey"):
        return str(event["idempotencyKey"])
    for key in ("CaseID", "RequestId", "CorrelationID"):
        if event.get(key):
            return str(event[key])
    return _sha256(_stable_json(event))


def _validate_event_fields(event: Dict[str, Any]) -> Dict[str, Any]:
    """Valida e normaliza campos do evento conforme Parâmetros 2STE"""
    case_id = event.get("CaseID")
    tenant_id = event.get("TenantID")
    correlation_id = event.get("CorrelationID") or case_id
    process_type = event.get("ProcessType")
    sub_type = event.get("SubType")
    document_id = event.get("DocumentID")
    timestamp = event.get("Timestamp") or datetime.utcnow().isoformat()

    if not case_id or not tenant_id or not correlation_id:
        raise ValueError("Campos obrigatórios ausentes: CaseID, TenantID, CorrelationID")

    return {
        "case_id": case_id,
        "tenant_id": tenant_id,
        "correlation_id": correlation_id,
        "process_type": process_type,
        "sub_type": sub_type,
        "document_id": document_id,
        "timestamp": timestamp,
        "raw_event": event,
    }


def _idempotency_get(id_key: str) -> Optional[Dict[str, Any]]:
    """Verifica no DynamoDB se a chave já foi processada"""
    if LOCAL_SIMULATE:
        p = f"/tmp/idemp_{id_key}"
        if os.path.exists(p):
            with open(p, "r", encoding="utf-8") as f:
                return json.load(f)
        return None

    try:
        r = ddb.get_item(TableName=DDB_IDEMPOTENCY, Key={"id": {"S": id_key}})
        return r.get("Item")
    except ClientError as e:
        logger.warning("Erro ao acessar DynamoDB: %s", e)
        return None


def _idempotency_put(id_key: str, status: str, message_id: str = "") -> None:
    """Registra item de idempotência no DynamoDB"""
    now = int(time.time())
    ttl = now + TTL_SECONDS
    data = {
        "id": {"S": id_key},
        "status": {"S": status},
        "messageId": {"S": message_id},
        "timestamp": {"N": str(now)},
        "ttl": {"N": str(ttl)},
    }

    if LOCAL_SIMULATE:
        with open(f"/tmp/idemp_{id_key}", "w", encoding="utf-8") as f:
            json.dump(data, f)
        return

    try:
        ddb.put_item(TableName=DDB_IDEMPOTENCY, Item=data)
    except ClientError as e:
        logger.error("Falha ao salvar idempotência: %s", e)


def _build_envelope(event: Dict[str, Any]) -> Dict[str, Any]:
    """Cria envelope padrão de envio para SQS DLQ"""
    return {
        "timestamp": datetime.utcnow().isoformat(),
        "source": "IABS.TOOL_SQS_DLQ",
        "context": {
            "tenant": event.get("tenant_id"),
            "process_type": event.get("process_type"),
            "sub_type": event.get("sub_type"),
        },
        "correlation_id": event.get("correlation_id"),
        "payload": event.get("raw_event"),
    }


def _audit_log(event: Dict[str, Any], status: str, message: str = "") -> None:
    """Registra status e mensagem de auditoria"""
    entry = {
        "request_id": {"S": event.get("correlation_id")},
        "tenant_id": {"S": event.get("tenant_id")},
        "status": {"S": status},
        "message": {"S": message},
        "timestamp": {"N": str(int(time.time()))},
    }

    if LOCAL_SIMULATE:
        logger.info("[AUDIT] %s", json.dumps(entry, ensure_ascii=False))
        return

    try:
        ddb.put_item(TableName=DDB_AUDIT, Item=entry)
    except ClientError as e:
        logger.warning("Falha ao registrar auditoria: %s", e)


def _send_with_retry(envelope: Dict[str, Any], dedup_id: str, group_id: str) -> str:
    """Envia mensagem ao SQS DLQ FIFO com retry e backoff"""
    body = _stable_json(envelope)
    attempt = 0
    while attempt < MAX_RETRIES:
        attempt += 1
        try:
            if LOCAL_SIMULATE:
                msg_id = f"SIM-{_sha256(body)[:8]}"
                logger.info(f"[SQS_SIM] Envio simulado {msg_id}")
                return msg_id
            resp = sqs.send_message(
                QueueUrl=DLQ_URL,
                MessageBody=body,
                MessageGroupId=group_id,
                MessageDeduplicationId=dedup_id,
            )
            return resp.get("MessageId")
        except Exception as e:
            wait = min(MAX_BACKOFF, BACKOFF_BASE * (2 ** (attempt - 1))) + random.random()
            logger.warning("Falha no envio SQS tentativa %d: %s (aguardando %.2fs)", attempt, e, wait)
            time.sleep(wait)
    raise RuntimeError("Falha ao enviar mensagem para DLQ após múltiplas tentativas.")


# ===========================
# HANDLER PRINCIPAL
# ===========================
def lambda_handler(event: Dict[str, Any], context=None) -> Dict[str, Any]:
    try:
        e = _validate_event_fields(event)
    except ValueError as err:
        return {"status": "ERRO", "message": str(err)}

    if event.get("forceError"):
        _audit_log(e, "ERROR", "Falha simulada a pedido (forceError=True)")
        return {"status": "ERRO", "message": "Falha simulada a pedido (forceError=True)"}

    id_key = _derive_idempotency_key(e["raw_event"])
    existing = _idempotency_get(id_key)
    if existing:
        _audit_log(e, "IDEMPOTENT", "Requisição já processada")
        return {
            "status": "OK_IDEMPOTENT",
            "idempotencyKey": id_key,
            "message": "Registro já persistido (idempotente).",
        }

    envelope = _build_envelope(e)
    dedup_id = e["correlation_id"]
    group_id = e["tenant_id"]

    try:
        message_id = _send_with_retry(envelope, dedup_id, group_id)
        _idempotency_put(id_key, "SENT", message_id)
        _audit_log(e, "SENT", f"Mensagem enviada ID={message_id}")
        return {"status": "OK", "idempotencyKey": id_key, "dlqMessageId": message_id, "message": "Persistido na DLQ com sucesso."}
    except Exception as exc:
        _idempotency_put(id_key, "ERROR")
        _audit_log(e, "ERROR", str(exc))
        raise


# ===========================
# TESTE LOCAL
# ===========================
if __name__ == "__main__
