import os                     # Acesso a variáveis de ambiente (config via SAM)
import json                   # Serialização do payload para SQS
import boto3                  # SDK AWS (SQS, DynamoDB)
import logging                # Logs estruturados em CloudWatch
import hashlib                # Geração de hash para chave de idempotência
import time                   # Para timestamp e TTL
from typing import Any, Dict  # Tipagem opcional para clareza

# Configuração básica de logging com nível vindo do ambiente
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(level=LOG_LEVEL)
logger = logging.getLogger(__name__)

# Leitura de variáveis de ambiente necessárias
DLQ_URL = os.getenv("DLQ_URL")                         # URL da SQS DLQ
IDEMPOTENCY_TABLE = os.getenv("IDEMPOTENCY_TABLE")     # Nome da tabela DynamoDB
MESSAGE_GROUP_ID = os.getenv("MESSAGE_GROUP_ID", "integracao")  # GroupId para FIFO
IDEMPOTENCY_ENABLED = os.getenv("IDEMPOTENCY_ENABLED", "true").lower() == "true"

# Clientes boto3
sqs = boto3.client("sqs")
dynamodb = boto3.client("dynamodb")

def _normalize(obj: Any) -> str:
    """
    Normaliza um objeto Python para string JSON estável.
    Garante ordenação de chaves para hash consistente.
    """
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))

def _derive_idempotency_key(event: Dict[str, Any]) -> str:
    """
    Determina a chave de idempotência:
    - Prioriza event['idempotencyKey'] se existir.
    - Senão, usa event['requestId'] se fornecido.
    - Senão, calcula SHA-256 do payload normalizado.
    """
    if isinstance(event, dict):
        if "idempotencyKey" in event and event["idempotencyKey"]:
            return str(event["idempotencyKey"])
        if "requestId" in event and event["requestId"]:
            return str(event["requestId"])
    payload_str = _normalize(event)
    return hashlib.sha256(payload_str.encode("utf-8")).hexdigest()

def _idempotency_get(id_key: str) -> Dict[str, Any] | None:
    """
    Consulta a tabela de idempotência. Retorna o item (dict) se existir.
    """
    try:
        resp = dynamodb.get_item(
            TableName=IDEMPOTENCY_TABLE,
            Key={"id": {"S": id_key}},
            ConsistentRead=True,
        )
        return resp.get("Item")
    except Exception as e:
        logger.exception("Falha ao consultar idempotência: %s", e)
        # Em produção, pode-se optar por falhar fechado; aqui seguimos sem bloquear.
        return None

def _idempotency_put_if_absent(id_key: str, sqs_message_id: str | None, status: str, payload_hash: str, ttl_seconds: int = 86400) -> bool:
    """
    Registra a operação de idempotência apenas se ainda não existir (Conditional Put).
    Retorna True se inseriu, False se já existia.
    """
    now = int(time.time())
    ttl = now + ttl_seconds
    try:
        dynamodb.put_item(
            TableName=IDEMPOTENCY_TABLE,
            Item={
                "id": {"S": id_key},
                "status": {"S": status},             # 'SENT' | 'ERROR'
                "messageId": {"S": sqs_message_id or ""},
                "payloadHash": {"S": payload_hash},
                "createdAt": {"N": str(now)},
                "ttl": {"N": str(ttl)},
            },
            ConditionExpression="attribute_not_exists(#id)",
            ExpressionAttributeNames={"#id": "id"},
        )
        return True
    except dynamodb.exceptions.ConditionalCheckFailedException:
        # Já existe → idempotência evita duplicado
        return False

def _send_to_dlq(body: Dict[str, Any], dedup_id: str) -> str:
    """
    Envia a mensagem para a SQS DLQ FIFO com deduplicação.
    Retorna o MessageId da SQS.
    """
    # Monta o corpo como JSON (string)
    message_body = _normalize(body)

    # Envia usando MessageGroupId e MessageDeduplicationId (FIFO)
    resp = sqs.send_message(
        QueueUrl=DLQ_URL,
        MessageBody=message_body,
        MessageGroupId=MESSAGE_GROUP_ID,
        MessageDeduplicationId=dedup_id,
    )
    return resp["MessageId"]

def lambda_handler(event: Dict[str, Any], context) -> Dict[str, Any]:
    """
    Manipulador principal invocado pela Step Function INTEGRACAO.
    Objetivo: Persistir o 'event' no DLQ FIFO com idempotência opcional.
    """
    logger.info("Recebido evento: %s", _normalize(event))

    # Valida configurações críticas
    if not DLQ_URL:
        raise RuntimeError("Variável de ambiente DLQ_URL ausente")
    if IDEMPOTENCY_ENABLED and not IDEMPOTENCY_TABLE:
        raise RuntimeError("IDEMPOTENCY_ENABLED=true, porém IDEMPOTENCY_TABLE ausente")

    # Permite simular erro (para testes) com flag no evento
    if isinstance(event, dict) and event.get("forceError") is True:
        logger.error("forceError=True recebido, simulando falha controlada.")
        raise RuntimeError("Falha simulada a pedido do chamador (forceError=True)")

    # Determina chave de idempotência
    id_key = _derive_idempotency_key(event)
    logger.debug("Idempotency key: %s", id_key)

    # Gera um hash do payload para armazenar
    payload_hash = hashlib.sha256(_normalize(event).encode("utf-8")).hexdigest()

    # Caso idempotência esteja ativa: verifica existência
    if IDEMPOTENCY_ENABLED:
        existing = _idempotency_get(id_key)
        if existing:
            # Se já existe e está como SENT, retornamos sucesso idempotente
            status = existing.get("status", {}).get("S")
            message_id = existing.get("messageId", {}).get("S", "")
            logger.info("Operação idempotente: já registrada com status=%s, messageId=%s", status, message_id)
            return {
                "status": "OK_IDEMPOTENT",
                "idempotencyKey": id_key,
                "dlqMessageId": message_id,
                "message": "Registro previamente persistido (idempotente)."
            }

    # Monta envelope da mensagem com metadados úteis
    envelope = {
        "timestamp": int(time.time()),
        "source": "INTEGRACAO.Tool_SQS+DLQ",
        "payload": event,         # Guarda o evento bruto
        "context": {
            "functionName": context.function_name if context else None,
            "memoryLimitInMB": context.memory_limit_in_mb if context else None,
            "awsRequestId": context.aws_request_id if context else None,
        },
    }

    # Envia para a DLQ
    try:
        message_id = _send_to_dlq(envelope, dedup_id=id_key)
        logger.info("Mensagem enviada à DLQ com MessageId=%s", message_id)
    except Exception as e:
        logger.exception("Falha ao enviar à DLQ: %s", e)
        # Registra falha na tabela de idempotência se habilitado
        if IDEMPOTENCY_ENABLED:
            _idempotency_put_if_absent(id_key, None, status="ERROR", payload_hash=payload_hash)
        # Propaga o erro para Step Functions (será pego no Catch)
        raise

    # Após envio bem-sucedido, grava idempotência (se habilitado)
    if IDEMPOTENCY_ENABLED:
        inserted = _idempotency_put_if_absent(id_key, message_id, status="SENT", payload_hash=payload_hash)
        if not inserted:
            logger.info("Outro processo gravou idempotência simultaneamente; operação segue como idempotente.")

    # Resposta de sucesso para a Step Function
    return {
        "status": "OK",
        "idempotencyKey": id_key,
        "dlqMessageId": message_id,
        "message": "Persistido na DLQ com sucesso."
    }
# Fim do arquivo Tool_SQS+DLQ.py
# Este módulo é parte do IABS Core e deve ser usado em conjunto com Step Functions para 