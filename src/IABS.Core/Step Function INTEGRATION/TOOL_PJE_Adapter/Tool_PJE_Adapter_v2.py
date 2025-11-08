#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Tool_PJE_Adapter_v2.py
Versão v2 do adaptador para PJe (IABS Multitenant SaaS)

Objetivo:
- Integrar com o sistema PJe (Processo Judicial Eletrônico)
- Simular o comportamento em caso de falhas externas (PJe fora do ar, falhas AWS)
- Persistir resultados na KB (DynamoDB), S3 e notificar TOOL_Corpus
- Garantir retorno consistente ao Step Functions INTEGRATION_EXTERNA

"""

import os
import json
import time
import uuid
import random
import logging
from typing import Dict, Any, Optional

# boto3 é opcional (em ambiente de simulação pode não estar disponível)
try:
    import boto3
except Exception:
    boto3 = None

# -------------------- CONFIGURAÇÕES --------------------
SIMULATE = os.getenv("SIMULATE", "1") == "1"
AWS_REGION = os.getenv("AWS_REGION", "sa-east-1")

PJE_S3_BUCKET = os.getenv("PJE_S3_BUCKET", "iabs-pje-results")
PJE_KB_DDB_TABLE = os.getenv("PJE_KB_DDB_TABLE", "KnowledgeBaseDocuments")
IABS_KBUPDATE_SNS_ARN = os.getenv("IABS_KBUPDATE_SNS_ARN")
PJE_DLQ_SQS_URL = os.getenv("PJE_DLQ_SQS_URL")

MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))
BACKOFF_SECONDS = int(os.getenv("BACKOFF_SECONDS", "2"))

logging.basicConfig()
logger = logging.getLogger("Tool_PJE_Adapter_v2")
logger.setLevel(os.getenv("LOG_LEVEL", "INFO"))


# -------------------- FUNÇÕES UTILITÁRIAS --------------------

def _now_iso() -> str:
    """Retorna data/hora UTC em formato ISO"""
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

def _gen_id(prefix: str = "PJE") -> str:
    """Gera um ID curto único"""
    return f"{prefix}-{uuid.uuid4().hex[:8]}"

# -------------------- PERSISTÊNCIA (S3 e DynamoDB) --------------------

def store_in_s3(tenant_id: str, case_id: str, payload: Dict[str, Any]) -> str:
    """Armazena o payload no S3 (ou simula)"""
    key = f"{tenant_id}/{case_id}/pje/{_gen_id()}.json"
    if SIMULATE or boto3 is None:
        logger.info("[SIM] Armazenando no S3 simulado -> %s", key)
        return f"[SIMULADO] s3://{PJE_S3_BUCKET}/{key}"

    s3 = boto3.client("s3", region_name=AWS_REGION)
    s3.put_object(
        Bucket=PJE_S3_BUCKET,
        Key=key,
        Body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json"
    )
    return f"s3://{PJE_S3_BUCKET}/{key}"

def persist_kb_document(record: Dict[str, Any]) -> None:
    """Grava o registro no DynamoDB (ou simula)"""
    if SIMULATE or boto3 is None:
        logger.info("[SIM] Persistindo na KB simulado -> %s", record.get("document_id"))
        return
    ddb = boto3.resource("dynamodb", region_name=AWS_REGION)
    table = ddb.Table(PJE_KB_DDB_TABLE)
    table.put_item(Item=record)


def send_to_dlq(event: Dict[str, Any], error_message: str, cause: Optional[str] = None) -> None:
    """Envia o evento para DLQ (ou simula)"""
    payload = {
        "id": _gen_id("DLQ"),
        "received_at": _now_iso(),
        "original_event": event,
        "error_message": error_message,
        "simulation_cause": cause,
    }
    if SIMULATE or boto3 is None or not PJE_DLQ_SQS_URL:
        logger.warning("[SIM] Envio à DLQ simulado -> causa=%s", cause)
        return

    sqs = boto3.client("sqs", region_name=AWS_REGION)
    sqs.send_message(
        QueueUrl=PJE_DLQ_SQS_URL,
        MessageBody=json.dumps(payload, ensure_ascii=False)
    )


def publish_sns(topic_arn: str, message: Dict[str, Any]) -> None:
    """Publica mensagem no SNS (ou simula)"""
    if not topic_arn:
        logger.debug("SNS não configurado; ignorando publish")
        return
    if SIMULATE or boto3 is None:
        logger.info("[SIM] Publicando SNS simulado -> %s", message.get("action"))
        return
    sns = boto3.client("sns", region_name=AWS_REGION)
    sns.publish(TopicArn=topic_arn, Message=json.dumps(message, ensure_ascii=False))


# -------------------- CHAMADA PJE (SIMULAÇÃO) --------------------

def simulate_pje_request(process_id: str) -> Dict[str, Any]:
    """
    Simula a consulta ao PJe.
    - 10% de chance: PJe fora do ar (ConnectionError)
    - 20% de chance: PermissionError
    - 70% de chance: Retorno OK
    """
    time.sleep(0.2)
    r = random.random()
    if r < 0.1:
        raise ConnectionError("PJe fora do ar (simulado)")
    if r < 0.3:
        raise PermissionError("Falha de autenticação (simulado)")
    return {
        "process_id": process_id,
        "last_movement": "Decisão interlocutória",
        "status": "Em andamento",
        "summary": f"Processo {process_id} recuperado com sucesso (simulado)",
        "retrieved_at": _now_iso()
    }

# -------------------- HANDLER PRINCIPAL --------------------

def lambda_handler(event: Dict[str, Any], context: Optional[Any] = None) -> Dict[str, Any]:
    """Função principal compatível com AWS Lambda"""
    logger.info("TOOL_PJE_Adapter_v2 executando...")

    payload = event.get("payload") or event
    process_id = (
        payload.get("process_id")
        or payload.get("ProcessID")
        or payload.get("processId")
    )

    if not process_id:
        err = "process_id ausente no evento"
        logger.error(err)
        send_to_dlq(payload, err, cause="MISSING_PROCESS_ID")
        return {"statusCode": 400, "body": {"message": err}}

    attempt = 0
    result = None
    last_exception = None
    simulation_cause = None

    while attempt < MAX_RETRIES:
        attempt += 1
        try:
            logger.info("Tentando consulta ao PJe (tentativa %d)...", attempt)
            result = simulate_pje_request(process_id)
            break
        except PermissionError as pe:
            logger.warning("PermissionError (tentativa %d): %s", attempt, str(pe))
            last_exception = pe
            time.sleep(BACKOFF_SECONDS)
        except ConnectionError as ce:
            logger.error("Falha de conexão com PJe: %s", str(ce))
            last_exception = ce
            simulation_cause = "PJe fora do ar (simulado)"
            break
        except Exception as e:
            logger.exception("Erro inesperado: %s", e)
            last_exception = e
            simulation_cause = "Falha genérica ao consultar PJe"
            break

    # Caso falhe, cria retorno simulado
    if result is None:
        simulation_cause = simulation_cause or "Falha após tentativas (simulado)"
        simulated_result = {
            "process_id": process_id,
            "status": "SIMULATED_RESULT",
            "note": f"Retorno simulado: {simulation_cause}",
            "retrieved_at": _now_iso()
        }
        send_to_dlq(payload, str(last_exception), cause=simulation_cause)
        persist_kb_document({
            "document_id": f"SIM_{process_id}_{_gen_id()}",
            "payload": simulated_result,
            "simulation_cause": simulation_cause
        })
        return {"statusCode": 202, "body": simulated_result}

    # Persistência normal
    try:
        s3_key = store_in_s3(payload.get("TenantID", "unknown"), payload.get("CaseID", "nocase"), result)
        persist_kb_document({
            "document_id": f"PJE_{process_id}_{_gen_id()}",
            "payload": result,
            "s3_key": s3_key
        })
    except Exception as e:
        logger.exception("Falha ao persistir no AWS: %s", e)
        simulation_cause = f"Falha AWS ({type(e).__name__})"
        simulated_result = {
            "process_id": process_id,
            "status": "SIMULATED_RESULT",
            "note": simulation_cause,
            "retrieved_at": _now_iso()
        }
        send_to_dlq(payload, str(e), cause=simulation_cause)
        return {"statusCode": 202, "body": simulated_result}

    return {"statusCode": 200, "body": result}


# -------------------- TESTE LOCAL --------------------
if __name__ == "__main__":
    event = {
        "TenantID": "TJ-SP",
        "CaseID": "PROC-2025-0001",
        "DocumentID": "DOC-PJE-001",
        "process_id": "0001234-56.2025.8.26.0000"
    }
    out = lambda_handler(event, None)
    print(json.dumps(out, indent=2, ensure_ascii=False))
from ingest_tool_output import ingest_tool_output
import json