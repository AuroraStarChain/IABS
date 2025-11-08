aimport json
import boto3
import logging
import os
import time
from botocore.exceptions import ClientError

# Configuração do logger
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Inicialização de clientes AWS
sqs = boto3.client("sqs")
dynamodb = boto3.resource("dynamodb")

# Nome da tabela DynamoDB para idempotência
DDB_TABLE = os.getenv("DDB_TABLE", "ToolExecutions")
# URL da fila DLQ
DLQ_URL = os.getenv("DLQ_URL", "https://sqs.us-east-1.amazonaws.com/123456789012/DLQ_TOOL_ICP_Signature")

# Função auxiliar para persistência de execução no DynamoDB (idempotência)
def save_execution_status(request_id, status, details=None):
    try:
        table = dynamodb.Table(DDB_TABLE)
        table.put_item(
            Item={
                "RequestId": request_id,
                "Status": status,
                "Details": details or {},
                "Timestamp": int(time.time())
            }
        )
        logger.info(f"[DYNAMODB] Execução salva para RequestId={request_id} com status={status}")
    except Exception as e:
        logger.error(f"[DYNAMODB] Erro ao salvar execução: {str(e)}")

# Função auxiliar para enviar falhas para DLQ
def send_to_dlq(request_id, error_message, event):
    try:
        message = {
            "RequestId": request_id,
            "Error": error_message,
            "Event": event
        }
        sqs.send_message(
            QueueUrl=DLQ_URL,
            MessageBody=json.dumps(message)
        )
        logger.error(f"[DLQ] Mensagem enviada para DLQ: {message}")
    except Exception as e:
        logger.error(f"[DLQ] Erro ao enviar mensagem para DLQ: {str(e)}")

# Função de ingestão de saída do Tool (simula integração com pipeline principal)
def ingest_tool_output(tool_name, document_id, text, metadata):
    output = {
        "tool_name": tool_name,
        "document_id": document_id,
        "text": text,
        "metadata": metadata
    }
    logger.info(f"[INGEST] Resultado do Tool gerado: {json.dumps(output)}")
    return output

# Função Lambda Handler
def lambda_handler(event, context):
    logger.info(f"[EVENT] Recebido: {json.dumps(event)}")

    request_id = event.get("RequestId", f"req_{int(time.time())}")
    document_id = event.get("DocumentId", "icp_001")
    retries = 3
    attempt = 0

    while attempt < retries:
        try:
            attempt += 1
            logger.info(f"[TRY] Tentativa {attempt}/{retries} para RequestId={request_id}")

            # --- Simulação da assinatura ICP-Brasil ---
            signed_text = f"Documento assinado digitalmente conforme ICP-Brasil."
            metadata = {"tipo": "assinatura", "padrao": "ICP-Brasil"}

            # Persistência de status de sucesso no DynamoDB
            save_execution_status(request_id, "SUCCESS", {"document_id": document_id})

            # Retorno ao workflow Step Functions
            result = ingest_tool_output(
                tool_name="TOOL_ICP_Signature",
                document_id=document_id,
                text=signed_text,
                metadata=metadata
            )
            logger.info(f"[SUCCESS] Execução concluída com sucesso para RequestId={request_id}")
            return {"status": "OK", "result": result}

        except ClientError as ce:
            logger.warning(f"[RETRY] Erro de cliente AWS na tentativa {attempt}: {str(ce)}")
            if attempt == retries:
                save_execution_status(request_id, "FAILED", {"error": str(ce)})
                send_to_dlq(request_id, str(ce), event)
                return {"status": "ERROR", "error": str(ce)}

        except Exception as e:
            logger.warning(f"[RETRY] Erro na tentativa {attempt}: {str(e)}")
            if attempt == retries:
                save_execution_status(request_id, "FAILED", {"error": str(e)})
                send_to_dlq(request_id, str(e), event)
                return {"status": "ERROR", "error": str(e)}
        time.sleep(2)  # Espera antes da próxima tentativa  
        logger.info(f"[RETRY] Aguardando 2 segundos antes da próxima tentativa.")
        