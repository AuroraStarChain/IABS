import json
import logging
import boto3
import os
import time
from botocore.exceptions import ClientError

# Configura logging detalhado
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Inicializa boto3 clients
dynamodb = boto3.resource('dynamodb')
sns = boto3.client('sns')

# Configurações de ambiente
TABLE_NAME = os.environ.get('TRACE_TABLE', 'Traceability')
DLQ_ARN = os.environ.get('DLQ_SNS_ARN')

# Função auxiliar para enviar mensagens para DLQ
def send_to_dlq(message):
    try:
        logger.warning("Enviando mensagem para DLQ...")
        sns.publish(
            TopicArn=DLQ_ARN,
            Message=json.dumps(message)
        )
        logger.info("Mensagem enviada para DLQ com sucesso.")
    except ClientError as e:
        logger.error(f"Falha ao enviar mensagem para DLQ: {e}")

# Função auxiliar de ingestão final
def ingest_tool_output(tool_name, document_id, text, metadata):
    logger.info(f"Ingest tool output: {tool_name}, {document_id}")
    # Aqui você pode integrar com o serviço de ingestão real
    logger.info(f"Texto: {text}")
    logger.info(f"Metadata: {metadata}")
    # Retorna um dict como saída da Lambda
    return {
        "tool_name": tool_name,
        "document_id": document_id,
        "status": "success",
        "text": text,
        "metadata": metadata
    }

# Função principal Lambda
def lambda_handler(event, context):
    """
    Evento de entrada esperado:
    {
        "document_id": "trace_001",
        "process_number": "2025/12345",
        "details": "Rastreabilidade do processo",
        "retry_count": 0
    }
    """
    logger.info(f"Evento recebido: {json.dumps(event)}")
    
    # Extrai informações do evento
    document_id = event.get("document_id", "trace_001")
    process_number = event.get("process_number", "0000/0000")
    details = event.get("details", "Rastreabilidade do processo")
    retry_count = event.get("retry_count", 0)
    
    try:
        # Simula gravação no DynamoDB
        table = dynamodb.Table(TABLE_NAME)
        table.put_item(
            Item={
                "DocumentID": document_id,
                "ProcessNumber": process_number,
                "Details": details,
                "Timestamp": int(time.time())
            }
        )
        logger.info(f"Registro salvo no DynamoDB: {document_id}")
        
        # Chamada final para ingest_tool_output
        output = ingest_tool_output(
            tool_name="TOOL_Traceability",
            document_id=document_id,
            text=f"Registro de rastreabilidade do processo nº {process_number}.",
            metadata={"tipo": "trilha", "entidade": "IABS"}
        )
        return output

    except ClientError as e:
        logger.error(f"Erro ao acessar DynamoDB: {e}")
        if retry_count < 3:
            logger.info(f"Tentativa {retry_count + 1}/3...")
            event["retry_count"] = retry_count + 1
            time.sleep(2)  # Delay simples antes de retry
            return lambda_handler(event, context)
        else:
            send_to_dlq(event)
            raise e
