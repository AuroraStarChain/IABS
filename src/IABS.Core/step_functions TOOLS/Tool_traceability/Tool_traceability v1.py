#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Tool_Traceability_v2.py

Versão atualizada do Tool_Traceability para o IABS Multitenant SaaS.
Principais recursos:
 - Validação de parâmetros de entrada (RecordID, TenantID, ContextType, etc.)
 - Persistência em DynamoDB (tabela configurável via ENV)
 - Backup opcional do evento em S3 (bucket via ENV)
 - Assinatura/IntegrityHash via AWS KMS (opcional, KEY_ID via ENV)
 - Retry com backoff exponencial para operações críticas (DynamoDB, S3)
 - DLQ (SQS) para eventos que falharem após tentativas
 - Publicação SNS para eventos críticos/alertas
 - TTL automático no item DynamoDB (retention_days via ENV)
 - Compatível com execução via AWS Lambda

Requisitos (pip): boto3, botocore

Ambiente (ENV vars recomendadas):
 - TRACE_TABLE_NAME       (DynamoDB table name)
 - TRACE_S3_BUCKET        (optional) s3 bucket where raw event JSON will be stored
 - TRACE_RETENTION_DAYS   (optional) integer days to keep traces in DynamoDB (default 180)
 - TRACE_KMS_KEY_ID       (optional) KMS key id to Sign integrity hash
 - TRACE_SNS_ARN          (optional) SNS topic for alerts
 - TRACE_DLQ_SQS_URL      (optional) SQS queue URL used as DLQ
 - AWS_REGION             (optional) AWS region

Documentação rápida das chaves do item DynamoDB gravado:
 - TraceID (PK) -> uuid (RecordID-based)
 - TenantID
 - ProcessID
 - ContextType
 - EventType
 - ToolName
 - UserID
 - Status
 - DataHash (sha256)
 - IntegritySignature (base64) -> assinatura KMS (se configurada)
 - RawS3Uri (se armazenado)
 - StoredAt (timestamp)
 - TTL (epoch seconds)
 - Metadata (map)
 - EventVersion

"""

from __future__ import annotations

import os
import json
import time
import logging
import traceback
import hashlib
import base64
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Optional

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(os.environ.get("LOG_LEVEL", "INFO"))

# ENV configuration
TRACE_TABLE_NAME = os.environ.get("TRACE_TABLE_NAME", "TraceabilityTable")
TRACE_S3_BUCKET = os.environ.get("TRACE_S3_BUCKET")
TRACE_RETENTION_DAYS = int(os.environ.get("TRACE_RETENTION_DAYS", "180"))
TRACE_KMS_KEY_ID = os.environ.get("TRACE_KMS_KEY_ID")
TRACE_SNS_ARN = os.environ.get("TRACE_SNS_ARN")
TRACE_DLQ_SQS_URL = os.environ.get("TRACE_DLQ_SQS_URL")
AWS_REGION = os.environ.get("AWS_REGION")

# AWS clients
_session = boto3.session.Session()
_dynamodb = _session.resource("dynamodb", region_name=AWS_REGION)
_dynamo_table = _dynamodb.Table(TRACE_TABLE_NAME)
_s3 = _session.client("s3", region_name=AWS_REGION)
_kms = _session.client("kms", region_name=AWS_REGION)
_sns = _session.client("sns", region_name=AWS_REGION)
_sqs = _session.client("sqs", region_name=AWS_REGION)

# Retry/backoff configuration
MAX_RETRIES = 5
BASE_BACKOFF = 0.5  # seconds


# -----------------------------
# Utility helpers
# -----------------------------

def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def epoch_plus_days(days: int) -> int:
    return int(time.time()) + days * 24 * 3600


def compute_sha256_hex(data: Any) -> str:
    """Compute sha256 of JSON-serialized data (stable keys).
    Returns hex string.
    """
    serialized = json.dumps(data, sort_keys=True, ensure_ascii=False)
    h = hashlib.sha256(serialized.encode("utf-8")).hexdigest()
    return h


def sign_with_kms(message: str) -> Optional[str]:
    """Sign the message using KMS Sign API (requires asymmetric key with 'SIGN' usage).
    Returns base64 signature string or None if not configured.
    """
    if not TRACE_KMS_KEY_ID:
        return None
    try:
        # We sign the raw message bytes (sha256 digest) with KMS
        digest = hashlib.sha256(message.encode("utf-8")).digest()
        resp = _kms.sign(
            KeyId=TRACE_KMS_KEY_ID,
            Message=digest,
            MessageType="DIGEST",
            SigningAlgorithm="RSASSA_PKCS1_V1_5_SHA_256",
        )
        signature = base64.b64encode(resp["Signature"]).decode("utf-8")
        return signature
    except ClientError as e:
        logger.exception("KMS sign failed: %s", e)
        return None


def retry_with_backoff(fn, *args, **kwargs):
    last_exc = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            return fn(*args, **kwargs)
        except Exception as e:
            last_exc = e
            backoff = BASE_BACKOFF * (2 ** (attempt - 1))
            jitter = backoff * 0.1
            sleep_time = backoff + (jitter * (0.5 - os.urandom(1)[0] / 255.0))
            logger.warning("Attempt %s failed for %s. Retrying in %.2fs", attempt, fn.__name__, sleep_time)
            time.sleep(max(0.1, sleep_time))
    # exhausted
    raise last_exc


# -----------------------------
# Core persistence functions
# -----------------------------

def put_item_dynamodb(item: Dict[str, Any]) -> Dict[str, Any]:
    """Put item into DynamoDB table with conditional write to avoid duplicates.
    Uses RecordID as primary identifier (TraceID). If an item with same TraceID exists,
    we can either overwrite or return existing depending on behavior desired. Here we use
    conditional put with attribute_not_exists to ensure idempotency on initial insert.
    """
    def _put():
        return _dynamo_table.put_item(
            Item=item,
            ConditionExpression="attribute_not_exists(TraceID)",
        )

    return retry_with_backoff(_put)


def s3_put_raw_event(key: str, data: Dict[str, Any]):
    if not TRACE_S3_BUCKET:
        return None

    body = json.dumps(data, ensure_ascii=False).encode("utf-8")

    def _put():
        return _s3.put_object(Bucket=TRACE_S3_BUCKET, Key=key, Body=body)

    return retry_with_backoff(_put)


def publish_sns(message: str, subject: Optional[str] = None):
    if not TRACE_SNS_ARN:
        logger.debug("SNS ARN not configured; skipping publish.")
        return None

    def _pub():
        return _sns.publish(TopicArn=TRACE_SNS_ARN, Message=message, Subject=subject or "Traceability Alert")

    return retry_with_backoff(_pub)


def send_to_dlq(message_body: Dict[str, Any]):
    if not TRACE_DLQ_SQS_URL:
        logger.debug("DLQ SQS URL not configured; skipping DLQ.")
        return None

    def _send():
        return _sqs.send_message(QueueUrl=TRACE_DLQ_SQS_URL, MessageBody=json.dumps(message_body, ensure_ascii=False))

    return retry_with_backoff(_send)


# -----------------------------
# Validation
# -----------------------------

REQUIRED_FIELDS = [
    "RecordID",
    "TenantID",
    "EventType",
    "Timestamp",
    "ToolName",
    "Status",
]

OPTIONAL_FIELDS = ["ProcessID", "DocumentID", "UserID", "Metadata", "ContextType", "EventVersion", "NormReference"]


class ValidationError(Exception):
    pass


def validate_event(event: Dict[str, Any]) -> Dict[str, Any]:
    """Validate and normalize the incoming event payload. Returns normalized event.
    Raises ValidationError on missing/invalid fields.
    """
    missing = [f for f in REQUIRED_FIELDS if f not in event or event.get(f) is None]
    if missing:
        raise ValidationError(f"Missing required fields: {missing}")

    # Normalize keys
    ev = dict(event)

    # Ensure Timestamp parseable - keep as ISO
    try:
        # basic check
        datetime.fromisoformat(ev["Timestamp"].replace("Z", "+00:00"))
    except Exception:
        raise ValidationError("Timestamp must be ISO8601 string")

    # Defaults
    if "EventVersion" not in ev:
        ev["EventVersion"] = "1.0"

    if "ContextType" not in ev:
        ev["ContextType"] = "Unknown"

    return ev


# -----------------------------
# Lambda handler
# -----------------------------


def lambda_handler(event, context):
    logger.info("Tool_Traceability_v2 invoked: %s", json.dumps(event, ensure_ascii=False))

    try:
        ev = validate_event(event)
    except ValidationError as ve:
        logger.error("Validation error: %s", ve)
        publish_sns(json.dumps({"error": str(ve), "event": event}, ensure_ascii=False), subject="Traceability Validation Error")
        return {"status": "error", "message": str(ve)}

    # Compute data hash (sha256) of the event payload
    data_hash = compute_sha256_hex(ev)

    # Build the DynamoDB item
    trace_id = ev.get("RecordID") or str(uuid.uuid4())
    stored_at = now_iso()
    ttl_epoch = epoch_plus_days(TRACE_RETENTION_DAYS)

    item = {
        "TraceID": trace_id,
        "RecordID": ev.get("RecordID"),
        "TenantID": ev.get("TenantID"),
        "ContextType": ev.get("ContextType"),
        "ProcessID": ev.get("ProcessID", ""),
        "EventType": ev.get("EventType"),
        "EventVersion": ev.get("EventVersion"),
        "ToolName": ev.get("ToolName"),
        "UserID": ev.get("UserID", ""),
        "Status": ev.get("Status"),
        "DataHash": data_hash,
        "Metadata": ev.get("Metadata", {}),
        "StoredAt": stored_at,
        "TTL": ttl_epoch,
    }

    # Optional NormReference
    if ev.get("NormReference"):
        item["NormReference"] = ev.get("NormReference")

    # Sign integrity if KMS configured
    integrity_signature = None
    try:
        integrity_signature = sign_with_kms(data_hash)
        if integrity_signature:
            item["IntegritySignature"] = integrity_signature
    except Exception:
        logger.exception("Integrity signing failed; continuing without signature")

    # Attempt S3 backup of raw event (optional)
    s3_uri = None
    if TRACE_S3_BUCKET:
        try:
            s3_key = f"tracebacks/{ev.get('TenantID')}/{trace_id}.json"
            s3_put_raw_event(s3_key, ev)
            s3_uri = f"s3://{TRACE_S3_BUCKET}/{s3_key}"
            item["RawS3Uri"] = s3_uri
        except Exception:
            logger.exception("S3 backup failed; proceeding to DynamoDB write")

    # Write to DynamoDB
    try:
        put_item_dynamodb(item)
        logger.info("Trace stored successfully TraceID=%s", trace_id)

        # Optionally emit success notification (debug/info)
        return {
            "status": "ok",
            "TraceID": trace_id,
            "IntegritySignature": integrity_signature,
            "RawS3Uri": s3_uri,
        }

    except ClientError as e:
        # If ConditionalCheckFailedException, item exists already -> idempotent
        code = getattr(e, "response", {}).get("Error", {}).get("Code")
        logger.error("DynamoDB ClientError: %s", e)
        if code == "ConditionalCheckFailedException":
            logger.warning("Item already exists (idempotent). Returning existing TraceID=%s", trace_id)
            return {"status": "ok", "TraceID": trace_id, "note": "idempotent"}

        # For other errors, attempt DLQ + SNS alert
        try:
            send_to_dlq({"error": str(e), "item": item})
        except Exception:
            logger.exception("Failed to send to DLQ")

        publish_sns(json.dumps({"error": str(e), "trace_id": trace_id}, ensure_ascii=False), subject="Traceability Persistence Error")
        return {"status": "error", "message": str(e)}

    except Exception as ex:
        logger.exception("Unexpected error while storing trace: %s", ex)
        try:
            send_to_dlq({"error": str(ex), "item": item})
        except Exception:
            logger.exception("Failed to send to DLQ")
        publish_sns(json.dumps({"error": str(ex), "trace_id": trace_id}, ensure_ascii=False), subject="Traceability Error")
        return {"status": "error", "message": str(ex)}


# -----------------------------
# Local testing helper (invocation)
# -----------------------------
if __name__ == "__main__":
    # Example run local
    sample = {
        "RecordID": "trace-12345",
        "TenantID": "TJ-SP",
        "ContextType": "Judicial",
        "ProcessID": "PROC-2025-0001",
        "EventType": "SentencaPublicada",
        "Timestamp": now_iso(),
        "UserID": "magistrado_23",
        "ToolName": "TOOL_PJE_Adapter",
        "Status": "Success",
        "Metadata": {"Documento": "sentenca.pdf", "Origem": "PJE"},
    }

    print(json.dumps(lambda_handler(sample, None), indent=2, ensure_ascii=False))
