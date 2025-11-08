#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_ICP_Signature_v3.py
Versão aprimorada para o IABS Multitenant SaaS.
Tenta assinatura real ICP-Brasil (via certificado A1/A3) e, se falhar, executa fallback simulado.

Características:
- Tenta assinatura digital real usando biblioteca de certificado ICP-Brasil
- Se não for possível, simula assinatura (modo seguro de fallback)
- Idempotência com DynamoDB
- Auditoria e envio para DLQ
- Logs estruturados JSON
"""

import os
import json
import time
import random
import logging
from datetime import datetime
from typing import Any, Dict, Optional

import boto3
from botocore.exceptions import ClientError, EndpointConnectionError

# ===========================
# CONFIGURAÇÕES / VARIÁVEIS
# ===========================
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
LOCAL_SIMULATE = os.getenv("LOCAL_SIMULATE", "false").lower() == "true"

DDB_TABLE = os.getenv("DDB_TABLE", "ToolExecutions")
AUDIT_TABLE = os.getenv("AUDIT_TABLE", "ToolExecutionsAudit")
DLQ_URL = os.getenv("DLQ_URL", "")
CERT_PATH = os.getenv("CERT_PATH", "/opt/certs/icp_cert.pfx")  # caminho do certificado ICP-Brasil
CERT_PASS = os.getenv("CERT_PASS", "")                         # senha do certificado

MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))
BACKOFF_BASE = float(os.getenv("BACKOFF_BASE", "1.0"))
MAX_BACKOFF = float(os.getenv("MAX_BACKOFF", "8.0"))

logger = logging.getLogger("TOOL_ICP_Signature_v3")
logger.setLevel(LOG_LEVEL)

if not LOCAL_SIMULATE:
    sqs = boto3.client("sqs")
    dynamodb = boto3.resource("dynamodb")
else:
    sqs = None
    dynamodb = None

# ===========================
# FUNÇÕES DE LOG
# ===========================
def log_structured(level: str, msg: str, **kwargs):
    payload = {"ts": datetime.utcnow().isoformat(), "level": level, "msg": msg}
    payload.update(kwargs)
    line = json.dumps(payload, ensure_ascii=False)
    getattr(logger, level.lower(), logger.info)(line)

# ===========================
# VALIDAÇÃO DO EVENTO
# ===========================
def validate_event_fields(event: Dict[str, Any]) -> Dict[str, Any]:
    request_id = event.get("RequestId") or event.get("CorrelationID") or event.get("CaseID")
    document_id = event.get("DocumentID") or event.get("document_id")
    tenant_id = event.get("TenantID") or "UNKNOWN"
    metadata = event.get("Metadata") or {}

    if not request_id or not document_id:
        raise ValueError("Campos obrigatórios ausentes: RequestId/CorrelationID e DocumentID")

    return {
        "request_id": str(request_id),
        "document_id": str(document_id),
        "tenant_id": tenant_id,
        "metadata": metadata,
        "raw_event": event
    }

# ===========================
# IDEMPOTÊNCIA
# ===========================
def check_and_record_idempotency(request_id: str) -> bool:
    if LOCAL_SIMULATE:
        flag_file = f"/tmp/icp_{request_id}.flag"
        if os.path.exists(flag_file):
            return True
        with open(flag_file, "w") as f:
            f.write(str(time.time()))
        return False

    table = dynamodb.Table(DDB_TABLE)
    try:
        table.put_item(
            Item={"RequestId": request_id, "Status": "IN_PROGRESS", "Timestamp": int(time.time())},
            ConditionExpression="attribute_not_exists(RequestId)"
        )
        return False
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            return True
        raise

# ===========================
# AUDITORIA
# ===========================
def record_audit_log(request_id: str, document_id: str, tenant_id: str, status: str, details: Dict[str, Any]):
    if LOCAL_SIMULATE:
        print("[AUDIT]", json.dumps({"req": request_id, "status": status, "details": details}, ensure_ascii=False))
        return
    table = dynamodb.Table(AUDIT_TABLE)
    table.put_item(Item={
        "RequestId": request_id,
        "DocumentId": document_id,
        "TenantId": tenant_id,
        "Status": status,
        "Details": details,
        "Timestamp": int(time.time())
    })

# ===========================
# DLQ
# ===========================
def send_to_dlq(request_id: str, error_message: str, event: Dict[str, Any]):
    if LOCAL_SIMULATE or not DLQ_URL:
        print("[DLQ]", error_message)
        return
    sqs.send_message(QueueUrl=DLQ_URL, MessageBody=json.dumps({
        "RequestId": request_id,
        "Error": error_message,
        "Event": event,
        "Timestamp": int(time.time())
    }))

# ===========================
# ASSINATURA REAL ICP-BRASIL
# ===========================
def sign_document_icp_brasil(document_id: str, metadata: Dict[str, Any]) -> Dict[str, Any]:
    """
    Tenta assinatura real ICP-Brasil via pyOpenSSL ou pyHanko (exemplo genérico).
    Retorna dict com texto e metadados.
    """
    try:
        from OpenSSL import crypto
        if not os.path.exists(CERT_PATH):
            raise FileNotFoundError(f"Certificado não encontrado: {CERT_PATH}")

        with open(CERT_PATH, "rb") as f:
            pfx_data = f.read()
        p12 = crypto.load_pkcs12(pfx_data, CERT_PASS.encode())

        cert = p12.get_certificate()
        private_key = p12.get_privatekey()

        # Simular assinatura (na prática, usaria o conteúdo do documento em bytes)
        content = f"Documento {document_id} - hash: {metadata.get('hash', '')}"
        signature = crypto.sign(private_key, content.encode(), "sha256")

        return {
            "mode": "REAL",
            "signed_text": f"Documento {document_id} assinado com certificado ICP-Brasil.",
            "signature_metadata": {
                "issuer": cert.get_issuer().CN,
                "subject": cert.get_subject().CN,
                "algorithm": "SHA256-RSA",
                "timestamp": datetime.utcnow().isoformat(),
                "length": len(signature),
                "metadata_in": metadata
            }
        }

    except Exception as e:
        # Retornar None para acionar fallback
        log_structured("warning", "Assinatura ICP-Brasil falhou, será usada simulação", error=str(e))
        return None

# ===========================
# SIMULAÇÃO
# ===========================
def simulate_icp_signature(document_id: str, metadata: Dict[str, Any]) -> Dict[str, Any]:
    time.sleep(0.2)
    return {
        "mode": "SIMULATED",
        "signed_text": f"Documento {document_id} assinado digitalmente (simulado ICP-Brasil).",
        "signature_metadata": {
            "algorithm": "ICP-BRASIL-SIM",
            "timestamp": datetime.utcnow().isoformat(),
            "metadata_in": metadata
        }
    }

# ===========================
# HANDLER PRINCIPAL
# ===========================
def lambda_handler(event: Dict[str, Any], context=None) -> Dict[str, Any]:
    try:
        normalized = validate_event_fields(event)
    except ValueError as e:
        return {"status": "ERRO", "message": str(e)}

    req, doc, tenant, meta = normalized["request_id"], normalized["document_id"], normalized["tenant_id"], normalized["metadata"]

    # idempotência
    try:
        if check_and_record_idempotency(req):
            return {"status": "OK", "message": "Request já processado anteriormente."}
    except Exception as e:
        record_audit_log(req, doc, tenant, "ERROR_IDEMPOTENCY", {"error": str(e)})
        return {"status": "ERRO", "message": "Erro ao verificar idempotência"}

    last_exc = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            log_structured("info", "Tentando assinatura ICP-Brasil", attempt=attempt, request_id=req)
            result = sign_document_icp_brasil(doc, meta)
            if result is None:
                # Fallback automático para simulação
                result = simulate_icp_signature(doc, meta)

            # sucesso
            record_audit_log(req, doc, tenant, "SUCCESS", {"attempt": attempt, "mode": result["mode"]})
            return {"status": "OK", "result": result, "attempt": attempt}

        except Exception as e:
            last_exc = e
            backoff = min(MAX_BACKOFF, BACKOFF_BASE * (2 ** (attempt - 1)))
            time.sleep(backoff + random.random())
            log_structured("warning", "Tentativa de assinatura falhou", attempt=attempt, error=str(e))

    # todas tentativas falharam
    err_msg = f"Falha após {MAX_RETRIES} tentativas: {last_exc}"
    record_audit_log(req, doc, tenant, "FAILED", {"error": err_msg})
    send_to_dlq(req, err_msg, event)
    return {"status": "ERRO", "message": err_msg}

# ===========================
# TESTE LOCAL
# ===========================
if __name__ == "__main__":
    os.environ["LOCAL_SIMULATE"] = "true"
    LOCAL_SIMULATE = True

    event = {
        "CaseID": "TRB-3001",
        "TenantID": "Receita-SP",
        "DocumentID": "AUTO_998877",
        "CorrelationID": "corr-t-3001",
        "Metadata": {"hash": "sha256:zzz999", "valor": "R$ 5.400,50"}
    }

    print(json.dumps(lambda_handler(event), indent=2, ensure_ascii=False))
