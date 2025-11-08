import json
import boto3
import logging
import time
from botocore.exceptions import ClientError
from ingest import ingest_tool_output

# Configura logging detalhado
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Inicializa clientes AWS
sqs = boto3.client("sqs")
dynamodb = boto3.resource("dynamodb")

# Variáveis de ambiente (DLQ e tabela DynamoDB de idempotência)
import os
DLQ_URL = os.getenv("DLQ_URL")
IDEMPOTENCY_TABLE = os.getenv("IDEMPOTENCY_TABLE", "ToolSEIInterfaceIdempotency")

def handler(event, context):
    """
    Lambda TOOL_SEI_Interface:
    Simula integração com SEI (protocolo de documento),
    com retries automáticos, logs detalhados e envio para DLQ em falha.
    """

    logger.info(f"[TOOL_SEI_Interface] Evento recebido: {json.dumps(event)}")

    # Extrai dados básicos do evento
    request_id = event.get("RequestId", "N/A")
    document_id = event.get("DocumentId", "sei_001")
    action = event.get("Action", "PROTOCOLO")

    # Idempotência: verifica se já processamos esse RequestId
    if is_already_processed(request_id):
        logger.warning(f"[TOOL_SEI_Interface] RequestId {request_id} já processado, ignorando.")
        return {"status": "DUPLICATED", "request_id": request_id}

    try:
        # Retry automático em caso de falha simulada
        max_retries = 3
        for attempt in range(1, max_retries + 1):
            try:
                logger.info(f"[TOOL_SEI_Interface] Tentativa {attempt}/{max_retries} para integração SEI.")

                # Simula chamada ao SEI (poderia ser API REST ou SOAP real)
                protocolo = f"78910"
                response_text = f"Documento protocolado no SEI com número {protocolo}."

                # Marca no DynamoDB como processado
                mark_as_processed(request_id)

                # Chamada para ingestão padronizada
                ingest_tool_output(
                    tool_name="TOOL_SEI_Interface",
                    document_id=document_id,
                    text=response_text,
                    metadata={"tipo": "protocolo", "sistema": "SEI"}
                )

                logger.info(f"[TOOL_SEI_Interface] Sucesso na integração com SEI.")
                return {
                    "status": "OK",
                    "request_id": request_id,
                    "document_id": document_id,
                    "protocolo": protocolo,
                    "mensagem": response_text
                }

            except Exception as e:
                logger.error(f"[TOOL_SEI_Interface] Erro na tentativa {attempt}: {str(e)}")
                if attempt < max_retries:
                    time.sleep(2 ** attempt)  # backoff exponencial
                    continue
                else:
                    raise e

    except Exception as e:
        logger.error(f"[TOOL_SEI_Interface] Falha final: {str(e)}")
        send_to_dlq(event, str(e))
        return {"status": "ERROR", "request_id": request_id, "error": str(e)}

# ------------------------------
# Funções auxiliares
# ------------------------------

def send_to_dlq(event, error_message):
    """Envia evento e erro para DLQ SQS"""
    try:
        payload = {
            "event": event,
            "error": error_message
        }
        sqs.send_message(
            QueueUrl=DLQ_URL,
            MessageBody=json.dumps(payload)
        )
        logger.info("[TOOL_SEI_Interface] Evento enviado para DLQ.")
    except ClientError as e:
        logger.error(f"[TOOL_SEI_Interface] Erro ao enviar para DLQ: {str(e)}")

def is_already_processed(request_id):
    """Verifica idempotência no DynamoDB"""
    if not request_id or request_id == "N/A":
        return False
    table = dynamodb.Table(IDEMPOTENCY_TABLE)
    resp = table.get_item(Key={"RequestId": request_id})
    return "Item" in resp

def mark_as_processed(request_id):
    """Marca RequestId como processado"""
    if not request_id or request_id == "N/A":
        return
    table = dynamodb.Table(IDEMPOTENCY_TABLE)
    table.put_item(Item={"RequestId": request_id})
