#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Tool_SEI_Integration_v2.py

Versão v2 do adaptador SEI para IABS Multitenant SaaS.

Funcionalidades:
- Aceita payload no padrão 2STE (Parâmetros de saída para Event 2STE.txt).
- Verificação de idempotência (RequestId) usando DynamoDB (simulado se boto3 ausente).
- Tentativas com backoff exponencial (configurável).
- Simulação controlada de integração com SEI (sucesso, timeout, erro de permissão).
- Persistência em S3 e gravação em KB (DynamoDB).
- Notificação ao TOOL_Corpus via SNS.
- Envio para DLQ em falhas persistentes.
- Ao falhar serviços externos/AWS, retorna um resultado marcado como SIMULADO com campo `simulation_cause`.

Como usar:
- Em desenvolvimento, deixar SIMULATE=1 (padrão).
- Em produção, configurar variáveis de ambiente AWS, DynamoDB table names, S3 buckets, SNS topic e SQS DLQ.
"""

from __future__ import annotations
import os
import json
import time
import uuid
import logging
import random
from typing import Dict, Any, Optional

# boto3 é opcional — se ausente, o módulo roda em modo SIMULATE.
try:
    import boto3
except Exception:
    boto3 = None

# -------------------- CONFIGURAÇÃO via ENV --------------------
SIMULATE = os.getenv("SIMULATE", "1") == "1"
AWS_REGION = os.getenv("AWS_REGION", "sa-east-1")

# Nomes/URLs de recursos (configurar em produção)
SEI_S3_BUCKET = os.getenv("SEI_S3_BUCKET", "iabs-sei-results")
SEI_KB_DDB_TABLE = os.getenv("SEI_KB_DDB_TABLE", "KnowledgeBaseDocuments")
SEI_IDEMPOTENCY_TABLE = os.getenv("SEI_IDEMPOTENCY_TABLE", "IABS_SEI_Idempotency")
IABS_KBUPDATE_SNS_ARN = os.getenv("IABS_KBUPDATE_SNS_ARN")  # tópico para TOOL_Corpus
SEI_DLQ_SQS_URL = os.getenv("SEI_DLQ_SQS_URL")  # DLQ SQS (opcional)

# Retry/backoff
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))
BACKOFF_SECONDS = int(os.getenv("BACKOFF_SECONDS", "2"))

# Logging
logging.basicConfig()
logger = logging.getLogger("Tool_SEI_Integration_v2")
logger.setLevel(os.getenv("LOG_LEVEL", "INFO"))

# -------------------- UTILITÁRIOS --------------------

def _now_iso() -> str:
    """Timestamp ISO UTC."""
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

def _gen_id(prefix: str = "SEI") -> str:
    """Gera ID curto único para rastreio."""
    return f"{prefix}-{uuid.uuid4().hex[:8]}"

# -------------------- IDMPOTÊNCIA: DYNAMODB (ou SIMULADO) --------------------

def is_already_processed(request_id: str, tenant_id: Optional[str] = None) -> bool:
    """
    Verifica na tabela de idempotência se o RequestId já foi processado.
    Em SIMULATE retorna False (ou simula presença aleatória se desejar).
    """
    if not request_id:
        return False
    if SIMULATE or boto3 is None or not SEI_IDEMPOTENCY_TABLE:
        # modo simulado: para previsibilidade retornamos False (não processado)
        logger.debug("[SIM] is_already_processed -> False for %s", request_id)
        return False
    ddb = boto3.resource("dynamodb", region_name=AWS_REGION)
    table = ddb.Table(SEI_IDEMPOTENCY_TABLE)
    try:
        resp = table.get_item(Key={"request_id": request_id})
        return "Item" in resp
    except Exception:
        logger.exception("Erro ao verificar idempotência (continuando como não processado)")
        return False

def mark_as_processed(request_id: str, event: Dict[str, Any]) -> None:
    """
    Marca RequestId como processado (insere um registro na tabela de idempotência).
    Em SIMULATE apenas loga.
    """
    item = {
        "request_id": request_id,
        "tenant_id": event.get("TenantID"),
        "case_id": event.get("CaseID"),
        "document_id": event.get("DocumentID"),
        "action": event.get("Action"),
        "processed_at": _now_iso()
    }
    if SIMULATE or boto3 is None or not SEI_IDEMPOTENCY_TABLE:
        logger.info("[SIM] mark_as_processed -> %s", request_id)
        return
    ddb = boto3.resource("dynamodb", region_name=AWS_REGION)
    table = ddb.Table(SEI_IDEMPOTENCY_TABLE)
    try:
        table.put_item(Item=item)
    except Exception:
        logger.exception("Falha ao marcar idempotência (continuando)")

# -------------------- SIMULAÇÃO / INTEGRAÇÃO SEI --------------------

def simulate_sei_integration(document_id: str, action: str) -> Dict[str, Any]:
    """
    Simula a integração com SEI:
    - 10% chance: Timeout/ServiceUnavailable (ConnectionError)
    - 15% chance: PermissionError (acesso negado)
    - 75% chance: sucesso com número de protocolo simulado
    Retorna dicionário com protocolo, status e timestamp.
    """
    time.sleep(0.15)  # pequeno atraso simulado
    r = random.random()
    if r < 0.10:
        raise ConnectionError("SEI service unavailable (simulated)")
    if r < 0.25:
        raise PermissionError("SEI permission denied (simulated)")
    protocol = f"SEI-{int(time.time()) % 1000000}-{random.randint(100,999)}"
    return {
        "document_id": document_id,
        "action": action,
        "protocol_number": protocol,
        "status": "OK",
        "message": f"Protocolo {protocol} gerado com sucesso (simulado)",
        "processed_at": _now_iso()
    }

# -------------------- PERSISTÊNCIA: S3 e KB --------------------

def store_in_s3(tenant_id: str, case_id: str, payload: Dict[str, Any]) -> str:
    """
    Armazena JSON no S3 (ou simula).
    Retorna a chave S3 (ou string simulada).
    """
    key = f"{tenant_id or 'unknown'}/{case_id or 'nocase'}/sei/{_gen_id()}.json"
    if SIMULATE or boto3 is None:
        logger.info("[SIM] store_in_s3 -> %s", key)
        return f"[SIMULADO] s3://{SEI_S3_BUCKET}/{key}"
    s3 = boto3.client("s3", region_name=AWS_REGION)
    s3.put_object(Bucket=SEI_S3_BUCKET, Key=key, Body=json.dumps(payload, ensure_ascii=False).encode("utf-8"), ContentType="application/json")
    return f"s3://{SEI_S3_BUCKET}/{key}"

def persist_kb_document(item: Dict[str, Any]) -> None:
    """
    Persiste item na tabela KnowledgeBaseDocuments (ou simula).
    """
    if SIMULATE or boto3 is None or not SEI_KB_DDB_TABLE:
        logger.info("[SIM] persist_kb_document -> %s", item.get("document_id"))
        return
    ddb = boto3.resource("dynamodb", region_name=AWS_REGION)
    table = ddb.Table(SEI_KB_DDB_TABLE)
    try:
        table.put_item(Item=item)
    except Exception:
        logger.exception("Falha ao gravar KB document (continuando)")

# -------------------- DLQ (SQS ou Simulado) --------------------

def send_to_dlq(event: Dict[str, Any], error_message: str, cause: Optional[str] = None) -> None:
    """
    Envia evento para DLQ SQS (ou log simulado).
    Inclui campos de rastreio: CorrelationID, TenantID, CaseID, Timestamp e causa.
    """
    payload = {
        "id": _gen_id("DLQ"),
        "received_at": _now_iso(),
        "correlation_id": event.get("CorrelationID") or event.get("correlation") or _gen_id("CORR"),
        "tenant_id": event.get("TenantID"),
        "case_id": event.get("CaseID"),
        "request": event,
        "error_message": error_message,
        "simulation_cause": cause
    }
    if SIMULATE or boto3 is None or not SEI_DLQ_SQS_URL:
        logger.warning("[SIM] send_to_dlq -> %s | cause=%s", payload["id"], cause)
        return
    sqs = boto3.client("sqs", region_name=AWS_REGION)
    try:
        sqs.send_message(QueueUrl=SEI_DLQ_SQS_URL, MessageBody=json.dumps(payload, ensure_ascii=False))
    except Exception:
        logger.exception("Falha ao enviar para DLQ (continuando)")

# -------------------- NOTIFICAÇÃO AO TOOL_Corpus --------------------

def notify_tool_corpus(event: Dict[str, Any], s3_key: Optional[str]) -> None:
    """
    Publica mensagem no SNS para que o TOOL_Corpus indexe o protocolo / documento.
    """
    message = {
        "action": "index_tool_output",
        "tool": "TOOL_SEI_Integration_v2",
        "tenant_id": event.get("TenantID"),
        "case_id": event.get("CaseID"),
        "document_id": event.get("DocumentID"),
        "s3_key": s3_key,
        "timestamp": _now_iso()
    }
    if not IABS_KBUPDATE_SNS_ARN:
        logger.debug("IABS_KBUPDATE_SNS_ARN não configurado; skip notify_tool_corpus")
        return
    if SIMULATE or boto3 is None:
        logger.info("[SIM] notify_tool_corpus -> %s", message)
        return
    sns = boto3.client("sns", region_name=AWS_REGION)
    try:
        sns.publish(TopicArn=IABS_KBUPDATE_SNS_ARN, Message=json.dumps(message, ensure_ascii=False))
    except Exception:
        logger.exception("Falha ao publicar SNS (continuando)")

# -------------------- BUILD RESPONSE PADRONIZADO --------------------

def build_response(event: Dict[str, Any], result: Dict[str, Any], status: str, simulation_cause: Optional[str] = None) -> Dict[str, Any]:
    """
    Monta resposta padronizada compatível com Step Functions / 2STE expectations.
    Inclui flag de 'simulation' quando aplicável.
    """
    resp = {
        "status": status,
        "tenant_id": event.get("TenantID"),
        "case_id": event.get("CaseID"),
        "document_id": event.get("DocumentID"),
        "request_id": event.get("RequestId") or event.get("request_id") or _gen_id("REQ"),
        "tool": "TOOL_SEI_Integration_v2",
        "result": result,
        "processed_at": _now_iso(),
    }
    if simulation_cause:
        resp["simulation"] = True
        resp["simulation_cause"] = simulation_cause
    else:
        resp["simulation"] = False
    return resp

# -------------------- HANDLER PRINCIPAL (ENTRYPOINT LAMBDA) --------------------

REQUIRED_2STE_FIELDS = ["TenantID", "CaseID", "DocumentID", "Timestamp"]

def handler(event: Dict[str, Any], context: Optional[Any] = None) -> Dict[str, Any]:
    """
    Entrypoint principal (compatível com Lambda).
    - Extrai RequestId (ou gera)
    - Verifica idempotência
    - Tenta integração SEI com retries/backoff
    - Em sucesso: persiste KB, armazena em S3, notifica corpus e retorna OK
    - Em falha persistente: envia para DLQ e retorna simulated result com causa
    """
    logger.info("TOOL_SEI_Integration_v2 invoked; SIMULATE=%s", SIMULATE)
    payload = event.get("payload") or event

    # valida campos mínimos (loga se faltar)
    missing = [f for f in REQUIRED_2STE_FIELDS if not payload.get(f)]
    if missing:
        logger.warning("Campos 2STE faltando: %s", missing)

    # extrai RequestId / RequestId pode vir com vários nomes
    request_id = payload.get("RequestId") or payload.get("request_id") or payload.get("RequestID") or _gen_id("REQ")
    document_id = payload.get("DocumentID") or payload.get("document") and payload.get("document").get("id") or _gen_id("DOC")
    action = payload.get("Action") or payload.get("action") or "PROTOCOLO"

    # idempotência: se já processado, retorna DUPLICATED
    try:
        if is_already_processed(request_id, payload.get("TenantID")):
            logger.info("RequestId %s já processado -> returning DUPLICATED", request_id)
            resp = build_response(payload, {"message": "DUPLICATED"}, status="duplicated")
            return {"statusCode": 200, "body": resp}
    except Exception:
        logger.exception("Falha ao verificar idempotência; continuando")

    # tentativas com backoff para integração SEI
    attempt = 0
    last_exc = None
    simulation_cause = None
    result = None

    while attempt < MAX_RETRIES:
        attempt += 1
        try:
            logger.info("SEI integration attempt %d for request %s", attempt, request_id)
            # aqui usamos a simulação; em produção, substituir por chamada real ao SEI
            result = simulate_sei_integration(document_id, action) if SIMULATE else simulate_sei_integration(document_id, action)
            logger.info("SEI integration success for request %s", request_id)
            break
        except PermissionError as pe:
            logger.warning("PermissionError (attempt %d): %s", attempt, str(pe))
            last_exc = pe
            time.sleep(BACKOFF_SECONDS * (2 ** (attempt - 1)))
            continue  # retry for PermissionError
        except ConnectionError as ce:
            logger.error("ConnectionError contacting SEI: %s", str(ce))
            last_exc = ce
            simulation_cause = "SEI service unavailable (simulated)"
            break  # abort retries and go to simulated result
        except Exception as e:
            logger.exception("Unexpected error calling SEI: %s", e)
            last_exc = e
            simulation_cause = "Unexpected error contacting SEI"
            break

    # se não obteve resultado real
    if result is None:
        # registra DLQ com informação e retorna resultado simulado
        cause = simulation_cause or ("PermissionError after retries" if isinstance(last_exc, PermissionError) else "Unknown failure")
        logger.warning("SEI integration failed for request %s, cause=%s", request_id, cause)
        send_to_dlq(payload, str(last_exc) if last_exc else "No exception captured", cause=cause)
        # cria resultado simulado
        simulated = {
            "document_id": document_id,
            "action": action,
            "protocol_number": f"SIM-{_gen_id()}",
            "status": "SIMULATED_RESULT",
            "note": f"Retorno simulado devido a: {cause}",
            "processed_at": _now_iso()
        }
        # persistir simulado em KB e S3 (tentar e ignorar falhas)
        try:
            kb_item = {
                "document_id": f"SIM_{document_id}_{_gen_id()}",
                "tenant_id": payload.get("TenantID"),
                "case_id": payload.get("CaseID"),
                "payload": simulated,
                "simulation_cause": cause,
                "ingested_at": _now_iso()
            }
            persist_kb_document(kb_item)
            s3_key = store_in_s3(payload.get("TenantID", "unknown"), payload.get("CaseID", "nocase"), simulated)
            notify_tool_corpus(payload, s3_key)
        except Exception:
            logger.exception("Falha ao persistir/notify resultado simulado (continuando)")

        resp = build_response(payload, simulated, status="simulated", simulation_cause=cause)
        return {"statusCode": 202, "body": resp}

    # se obteve resultado real: marca como processado, persiste e notifica
    try:
        mark_as_processed(request_id, payload)
        # persistir KB
        kb_item = {
            "document_id": f"P_{result.get('protocol_number')}_{_gen_id()}",
            "tenant_id": payload.get("TenantID"),
            "case_id": payload.get("CaseID"),
            "payload": result,
            "ingested_at": _now_iso()
        }
        persist_kb_document(kb_item)
        # armazenar em S3 e notificar corpus
        s3_key = store_in_s3(payload.get("TenantID", "unknown"), payload.get("CaseID", "nocase"), result)
        notify_tool_corpus(payload, s3_key)
    except Exception as e:
        # falha de persistência AWS -> enviar DLQ e retornar simulado indicando causa AWS
        logger.exception("Falha ao persistir resultado real: %s", e)
        send_to_dlq(payload, str(e), cause="AWS persistence failure (simulated)")
        simulated = {
            "document_id": document_id,
            "action": action,
            "protocol_number": f"SIM-{_gen_id()}",
            "status": "SIMULATED_RESULT",
            "note": "Falha ao persistir em AWS; retorno simulado",
            "processed_at": _now_iso()
        }
        try:
            persist_kb_document({"document_id": f"SIM_{document_id}_{_gen_id()}", "payload": simulated, "ingested_at": _now_iso()})
            store_in_s3(payload.get("TenantID", "unknown"), payload.get("CaseID", "nocase"), simulated)
            notify_tool_corpus(payload, None)
        except Exception:
            logger.exception("Falha ao persistir resultado simulado (continuando)")
        resp = build_response(payload, simulated, status="simulated", simulation_cause="AWS persistence failure")
        return {"statusCode": 202, "body": resp}

    # retorno final de sucesso
    resp = build_response(payload, result, status="ok", simulation_cause=None)
    return {"statusCode": 200, "body": resp}

# -------------------- TESTE LOCAL --------------------
if __name__ == "__main__":
    # Exemplo de evento no formato 2STE (adaptado)
    sample_event = {
        "TenantID": "TJ-SP",
        "CaseID": "JUD-2025-0001",
        "DocumentID": "DOC-SEI-0001",
        "RequestId": "REQ-2025-0001",
        "Action": "PROTOCOLO",
        "Timestamp": _now_iso(),
        "UserID": "system_test",
        # "payload": {...} optional nested payload
    }
    out = handler(sample_event, None)
    print(json.dumps(out, indent=2, ensure_ascii=False))
