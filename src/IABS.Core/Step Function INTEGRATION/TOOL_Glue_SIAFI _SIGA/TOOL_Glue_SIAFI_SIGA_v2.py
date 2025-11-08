#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_Glue_SIAFI_SIGA_v2.py
Versão aprimorada do orquestrador de integração SIAFI <-> SIGA para IABS Multitenant SaaS.

Características:
- Validação automática de campos (mapeia CaseID/CorrelationID -> request_id)
- Idempotência atômica com DynamoDB (ConditionExpression)
- Registro de auditoria no DynamoDB (IntegracaoAudit)
- Chamada síncrona da Lambda Tool_Glue_Job com retries/backoff e fallback
- Notificação via SNS (opcional)
- Logs estruturados (JSON) para CloudWatch
- Modo de simulação local (LOCAL_SIMULATE=true)
"""

import os
import json
import time
import logging
import random
from datetime import datetime
from typing import Dict, Any, Optional

import boto3
from botocore.exceptions import ClientError, EndpointConnectionError

# ---------------------------
# Config / Environment
# ---------------------------
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
LOCAL_SIMULATE = os.getenv("LOCAL_SIMULATE", "false").lower() == "true"

IDEMPOTENCY_TABLE = os.getenv("IDEMPOTENCY_TABLE", "IntegracaoIdempotencia")
AUDIT_TABLE = os.getenv("AUDIT_TABLE", "IntegracaoAudit")
GLUE_LAMBDA_NAME = os.getenv("GLUE_LAMBDA_NAME", "Tool_Glue_Job")
GLUE_LAMBDA_FALLBACK = os.getenv("GLUE_LAMBDA_FALLBACK", "Tool_Glue_Backup")
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "")  # opcional
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))
BACKOFF_BASE = float(os.getenv("BACKOFF_BASE", "0.5"))  # seconds

logger = logging.getLogger("TOOL_Glue_SIAFI_SIGA_v2")
logger.setLevel(LOG_LEVEL)

# boto3 clients (se não em modo local)
if not LOCAL_SIMULATE:
    dynamodb = boto3.resource("dynamodb")
    lambda_client = boto3.client("lambda")
    sns_client = boto3.client("sns")
else:
    dynamodb = None
    lambda_client = None
    sns_client = None

# ---------------------------
# Utilitários de logging
# ---------------------------
def log_structured(level: str, message: str, **kwargs):
    payload = {"message": message, "level": level, "timestamp": datetime.utcnow().isoformat()}
    payload.update(kwargs)
    if level.lower() == "info":
        logger.info(json.dumps(payload, ensure_ascii=False))
    elif level.lower() == "warning":
        logger.warning(json.dumps(payload, ensure_ascii=False))
    elif level.lower() == "error":
        logger.error(json.dumps(payload, ensure_ascii=False))
    else:
        logger.debug(json.dumps(payload, ensure_ascii=False))

# ---------------------------
# Validação / Mapeamento do evento
# ---------------------------
def validate_event_fields(event: Dict[str, Any]) -> Dict[str, Any]:
    """
    Valida e normaliza o evento recebido.
    Mapeia possíveis campos (CaseID / CorrelationID) para request_id.
    Retorna dicionário com chaves: request_id, sistema, dados, tenant_id, correlation_id, workflow_arn, metadata
    Lança ValueError se inválido.
    """
    # possíveis locais para request id
    request_id = event.get("request_id") or event.get("RequestID") \
        or event.get("CorrelationID") or event.get("CorrelationId") or event.get("CaseID") or event.get("CaseId")

    sistema = event.get("sistema") or event.get("Sistema") or event.get("target_system")
    # dados podem ser um objeto montado a partir dos parâmetros do arquivo "Parâmetros..."
    dados = event.get("dados") or event.get("data") or {
        "DocumentID": event.get("DocumentID"),
        "S3Key": event.get("S3Key"),
        "Metadata": event.get("Metadata"),
        "ProcessType": event.get("ProcessType"),
        "SubType": event.get("SubType")
    }

    tenant_id = event.get("TenantID") or event.get("tenant_id") or event.get("tenant")
    correlation_id = event.get("CorrelationID") or event.get("CorrelationId") or request_id
    workflow_arn = event.get("WorkflowARN") or event.get("workflow_arn")
    timestamp = event.get("Timestamp") or datetime.utcnow().isoformat()

    missing = []
    if not request_id:
        missing.append("request_id / CaseID / CorrelationID")
    if not sistema:
        missing.append("sistema (SIAFI|SIGA)")
    if not dados or not isinstance(dados, dict):
        missing.append("dados (payload de integração)")

    if missing:
        raise ValueError(f"Parâmetros obrigatórios ausentes: {', '.join(missing)}")

    normalized = {
        "request_id": str(request_id),
        "sistema": sistema,
        "dados": dados,
        "tenant_id": tenant_id or "UNKNOWN",
        "correlation_id": str(correlation_id),
        "workflow_arn": workflow_arn,
        "timestamp": timestamp
    }
    return normalized

# ---------------------------
# Idempotência (DynamoDB)
# ---------------------------
def check_and_record_idempotency(request_id: str, ttl_seconds: int = 86400) -> bool:
    """
    Tenta gravar um item de idempotência com ConditionExpression attribute_not_exists(request_id).
    Retorna True se já existia (ou seja, request já processado).
    Retorna False e grava quando for novo (item criado com timestamp).
    """
    if LOCAL_SIMULATE:
        # simulação local: manter estado simples em /tmp (não persistente)
        tmp_file = f"/tmp/idempotency_{request_id}.flag"
        if os.path.exists(tmp_file):
            return True
        with open(tmp_file, "w") as f:
            f.write(str(time.time()))
        return False

    table = dynamodb.Table(IDEMPOTENCY_TABLE)
    now_ts = int(time.time())
    ttl = now_ts + ttl_seconds
    try:
        # tentativa atômica: só insere se não existir
        table.put_item(
            Item={"request_id": request_id, "created_at": now_ts, "ttl": ttl},
            ConditionExpression="attribute_not_exists(request_id)"
        )
        log_structured("info", "Idempotency recorded (new request)", request_id=request_id)
        return False
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            log_structured("warning", "Request already processed (idempotency)", request_id=request_id)
            return True
        else:
            log_structured("error", "DynamoDB error on idempotency check", request_id=request_id, error=str(e))
            # Em caso de erro inesperado, propagar para Step Function decidir retry
            raise

# ---------------------------
# Registro de auditoria
# ---------------------------
def record_audit_log(normalized_event: Dict[str, Any], status: str, details: Optional[Dict[str, Any]] = None) -> None:
    """
    Grava um item de auditoria em tabela DynamoDB AUDIT_TABLE.
    """
    item = {
        "request_id": normalized_event["request_id"],
        "correlation_id": normalized_event["correlation_id"],
        "tenant_id": normalized_event["tenant_id"],
        "sistema": normalized_event["sistema"],
        "workflow_arn": normalized_event.get("workflow_arn"),
        "status": status,
        "timestamp": int(time.time()),
        "details": details or {}
    }
    if LOCAL_SIMULATE:
        print("[AUDIT SIM] ", json.dumps(item, ensure_ascii=False, indent=2))
        return

    try:
        table = dynamodb.Table(AUDIT_TABLE)
        # PutItem simples (pode ser expandido com índices secundários)
        table.put_item(Item=item)
        log_structured("info", "Audit recorded", request_id=normalized_event["request_id"], status=status)
    except ClientError as e:
        log_structured("error", "Failed to write audit log", request_id=normalized_event["request_id"], error=str(e))

# ---------------------------
# Invocar Tool_Glue_Job com retries + fallback
# ---------------------------
def call_tool_glue_with_retries(normalized_event: Dict[str, Any]) -> Dict[str, Any]:
    """
    Invoca a Lambda Tool_Glue_Job de forma síncrona com retries/backoff.
    Em caso de falha persistente, tenta fallback para GLUE_LAMBDA_FALLBACK.
    Retorna o resultado decodificado (dict).
    """
    payload = {
        "request_id": normalized_event["request_id"],
        "sistema": normalized_event["sistema"],
        "dados": normalized_event["dados"],
        "tenant_id": normalized_event["tenant_id"],
        "correlation_id": normalized_event["correlation_id"],
        "workflow_arn": normalized_event.get("workflow_arn"),
        "timestamp": normalized_event.get("timestamp")
    }

    if LOCAL_SIMULATE:
        # Simular resposta plausível
        time.sleep(0.2)
        return {"status": "OK", "message": f"Simulated integration for {normalized_event['sistema']}", "payload": payload}

    target_functions = [GLUE_LAMBDA_NAME]
    if GLUE_LAMBDA_FALLBACK:
        target_functions.append(GLUE_LAMBDA_FALLBACK)

    last_exc = None
    for func in target_functions:
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                log_structured("info", "Invoking Tool_Glue lambda", function=func, attempt=attempt, request_id=payload["request_id"])
                resp = lambda_client.invoke(
                    FunctionName=func,
                    InvocationType="RequestResponse",
                    Payload=json.dumps(payload).encode("utf-8")
                )
                # ler payload retornado
                if 'Payload' in resp:
                    raw = resp['Payload'].read()
                    try:
                        result = json.loads(raw)
                    except Exception:
                        # fallback: pode ser string JSON dentro de bytes
                        result = {"raw": raw.decode('utf-8')}
                else:
                    result = {"status": "ERRO", "message": "No Payload in lambda response"}
                log_structured("info", "Tool_Glue response", function=func, request_id=payload["request_id"], result= (result if isinstance(result, dict) else str(result) ))
                # considerar sucesso se status OK
                if isinstance(result, dict) and result.get("status", "OK").upper() == "OK":
                    return result
                # se não OK, lançar para retry
                last_exc = Exception(f"Tool_Glue returned non-OK: {result}")
                raise last_exc
            except (ClientError, EndpointConnectionError, Exception) as e:
                last_exc = e
                wait = BACKOFF_BASE * (2 ** (attempt - 1)) + random.random() * 0.1
                log_structured("warning", "Tool_Glue attempt failed, backing off", function=func, attempt=attempt, wait_seconds=wait, error=str(e))
                time.sleep(wait)
                continue
        # se exaustou retries do func atual, tenta próximo (fallback) ou encerra
        log_structured("warning", "Switching to next function (fallback) or aborting", function=func, request_id=payload["request_id"])

    # se todos falharam
    log_structured("error", "All attempts to call tool_glue failed", request_id=payload["request_id"], error=str(last_exc))
    raise last_exc

# ---------------------------
# Notificar via SNS (opcional)
# ---------------------------
def notify_result(normalized_event: Dict[str, Any], status_payload: Dict[str, Any]) -> None:
    if LOCAL_SIMULATE:
        print("[SNS SIMULATION] would publish:", json.dumps(status_payload, ensure_ascii=False, indent=2))
        return
    if not SNS_TOPIC_ARN:
        log_structured("info", "SNS_TOPIC_ARN not configured; skipping notify")
        return
    try:
        sns_client.publish(TopicArn=SNS_TOPIC_ARN, Message=json.dumps(status_payload, default=str), Subject=f"IntegrationResult:{normalized_event['request_id']}")
        log_structured("info", "SNS notification sent", request_id=normalized_event["request_id"])
    except ClientError as e:
        log_structured("error", "SNS publish failed", request_id=normalized_event["request_id"], error=str(e))

# ---------------------------
# Lambda handler principal
# ---------------------------
def lambda_handler(event: Dict[str, Any], context=None) -> Dict[str, Any]:
    """
    Handler invoked by Step Function INTEGRACAO or TOOLS.
    """
    try:
        normalized = validate_event_fields(event)
    except ValueError as ve:
        log_structured("error", "Invalid event", error=str(ve), event=event)
        return {"status": "ERRO", "mensagem": str(ve)}

    request_id = normalized["request_id"]
    try:
        already = check_and_record_idempotency(request_id)
    except Exception as e:
        # erro interno na checagem de idempotência -> retornar erro para Step Function (poderá re-tentar)
        record_audit_log(normalized, "ERROR_IDEMPOTENCY", {"error": str(e)})
        return {"status": "ERRO", "mensagem": "Erro ao verificar idempotência", "request_id": request_id, "error": str(e)}

    if already:
        record_audit_log(normalized, "SKIPPED_ALREADY_PROCESSED", {})
        return {"status": "OK", "mensagem": "Request já processado anteriormente.", "request_id": request_id}

    # chamar Tool_Glue
    try:
        glue_result = call_tool_glue_with_retries(normalized)
        # registrar sucesso na audit
        record_audit_log(normalized, "OK", {"glue_result": glue_result})
        # notificar (opcional)
        notify_result(normalized, {"request_id": request_id, "status": "OK", "result_summary": glue_result.get("message", "")})
        return {"status": "OK", "request_id": request_id, "resultado": glue_result}
    except Exception as e:
        err_msg = str(e)
        record_audit_log(normalized, "ERROR_TOOL_GLUE", {"error": err_msg})
        notify_result(normalized, {"request_id": request_id, "status": "ERRO", "error": err_msg})
        return {"status": "ERRO", "request_id": request_id, "mensagem": err_msg}

# ---------------------------
# Execução local (teste)
# ---------------------------
if __name__ == "__main__":
    # Ativar modo simulate local com variáveis de ambiente ou setar LOCAL_SIMULATE=true
    os.environ["LOCAL_SIMULATE"] = "true"
    LOCAL_SIMULATE = True

    sample_event_judicial = {
        "CaseID": "f5a3-7cde-91b2",
        "TenantID": "TJ-SP",
        "ProcessType": "Judicial",
        "DocumentID": "doc_2025_001",
        "S3Key": "s3://iabs-tjsp/docs/123.pdf",
        "CorrelationID": "corrid-9911-ABCD",
        "sistema": "SIAFI",
        "dados": {"numero_processo": "12345-2025.8.26.0001", "valor": 12000.00},
        "WorkflowARN": "arn:aws:states:...:stateMachine:INTEGRACAO"
    }

    sample_event_admin = {
        "CaseID": "A1123",
        "TenantID": "SEFAZ-SP",
        "ProcessType": "Administrativo",
        "CorrelationID": "corrid-2211-SEF",
        "sistema": "SIGA",
        "dados": {"protocolo": "PA-5555/2025", "unidade": "Fiscalização Norte"}
    }

    sample_event_tributario = {
        "CaseID": "TRB-2211",
        "TenantID": "Receita-SP",
        "ProcessType": "Tributário",
        "CorrelationID": "corrid-9988-TRB",
        "sistema": "SIAFI",
        "dados": {"auto_infracao": "998877", "valor": 5400.50, "vencimento": "2025-11-30"}
    }

    for ev in (sample_event_judicial, sample_event_admin, sample_event_tributario):
        print("--------------------------------------------------")
        print("Evento de teste: ", ev.get("ProcessType", "N/A"), "/", ev.get("sistema"))
        res = lambda_handler(ev)
        print("Resultado:", json.dumps(res, ensure_ascii=False, indent=2))
   