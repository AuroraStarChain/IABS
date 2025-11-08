import json
import logging
import os
import boto3
import time
from botocore.exceptions import ClientError

# Configuração de logging detalhado
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Inicialização do cliente SQS (para DLQ)
sqs = boto3.client("sqs")

# URL da fila DLQ (definida como variável de ambiente no SAM/CloudFormation)
DLQ_URL = os.environ.get("DLQ_URL", "")

# Função simulada ingest_tool_output (poderia enviar a outro sistema ou armazenar)
def ingest_tool_output(tool_name: str, document_id: str, text: str, metadata: dict):
    """
    Função que simula o envio do resultado processado do Tool.
    Aqui poderia ser integrado a DynamoDB, S3, ou outro sistema.
    """
    logger.info(f"[INGEST] Tool={tool_name}, DocID={document_id}, Text={text}, Metadata={metadata}")
    return {
        "tool_name": tool_name,
        "document_id": document_id,
        "text": text,
        "metadata": metadata
    }

# Retry simples exponencial
def retry_call(func, retries=3, backoff_in_seconds=2, *args, **kwargs):
    """
    Executa função com retries exponenciais em caso de falha.
    """
    for attempt in range(1, retries + 1):
        try:
            return func(*args, **kwargs)
        except Exception as e:
            logger.error(f"Tentativa {attempt} falhou: {str(e)}")
            if attempt == retries:
                raise
            sleep_time = backoff_in_seconds * attempt
            logger.info(f"Aguardando {sleep_time}s para retry...")
            time.sleep(sleep_time)

# Simulação de consulta de CNPJ (normalmente integraria API Receita Federal ou SERPRO)
def consulta_cnpj(cnpj: str) -> dict:
    """
    Mock de consulta de CNPJ.
    """
    # Apenas simula o retorno
    if cnpj == "12.345.678/0001-90":
        return {
            "cnpj": cnpj,
            "situacao": "ATIVA",
            "razao_social": "EMPRESA EXEMPLO LTDA"
        }
    else:
        raise ValueError("CNPJ não encontrado ou inválido")

def send_to_dlq(event, error_message):
    """
    Envia mensagem para DLQ em caso de falha.
    """
    if not DLQ_URL:
        logger.warning("DLQ_URL não configurado, mensagem não enviada")
        return

    try:
        sqs.send_message(
            QueueUrl=DLQ_URL,
            MessageBody=json.dumps({
                "event": event,
                "error": error_message
            })
        )
        logger.info("Mensagem enviada para DLQ com sucesso")
    except ClientError as e:
        logger.error(f"Erro ao enviar mensagem para DLQ: {str(e)}")

def lambda_handler(event, context):
    """
    Handler principal Lambda integrado ao Step Functions INTEGRATION_EXTERNA.
    """
    logger.info(f"Evento recebido: {json.dumps(event)}")

    try:
        # Extrair CNPJ do evento
        document_id = event.get("document_id", "cnpj_001")
        cnpj = event["cnpj"]

        # Realiza consulta com retries automáticos
        result = retry_call(consulta_cnpj, 3, 2, cnpj)

        # Monta resposta
        response_text = f"Consulta CNPJ: {result['cnpj']}, situação {result['situacao']}."
        metadata = {"tipo": "consulta", "fonte": "Receita Federal"}

        # Ingestão do resultado
        output = ingest_tool_output(
            tool_name="TOOL_CNPJ_Query",
            document_id=document_id,
            text=response_text,
            metadata=metadata
        )

        return {
            "statusCode": 200,
            "body": output
        }

    except Exception as e:
        logger.error(f"Erro no processamento: {str(e)}")

        # Enviar evento para DLQ antes de retornar falha
        send_to_dlq(event, str(e))

        return {
            "statusCode": 500,
            "body": {"error": str(e)}
        }
