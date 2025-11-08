import json
import boto3
import logging
import os
import time
import random
from botocore.exceptions import ClientError

# Configuração de logs detalhados
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Nome da fila DLQ passado por variável de ambiente
DLQ_URL = os.getenv("DLQ_URL", "https://sqs.us-east-1.amazonaws.com/123456789012/iabs-tools-dlq")

# Cliente AWS
sqs_client = boto3.client("sqs")

# Função simulada de ingestão no pipeline
def ingest_tool_output(tool_name, document_id, text, metadata):
    """
    Simula o envio do resultado processado para persistência no pipeline.
    """
    logger.info(f"[{tool_name}] Ingestão do resultado para DocumentID={document_id}")
    output = {
        "tool_name": tool_name,
        "document_id": document_id,
        "text": text,
        "metadata": metadata,
        "status": "success"
    }
    return output

# Simulação de chamada a um mecanismo RAG
def call_rag_engine(query: str, retries: int = 3, backoff: int = 2):
    """
    Simula chamada a um mecanismo RAG (Retrieval-Augmented Generation).
    Com retries automáticos em caso de falha.
    """
    attempt = 0
    while attempt < retries:
        try:
            # Simula chance de falha
            if random.random() < 0.2:  
                raise ClientError(
                    {"Error": {"Code": "ServiceUnavailable", "Message": "Falha temporária no RAG"}},
                    "call_rag_engine"
                )
            # Resposta simulada
            return f"Resposta gerada pelo RAG para consulta: {query}"
        except ClientError as e:
            logger.error(f"Erro ao acessar RAG Engine (tentativa {attempt+1}): {e}")
            attempt += 1
            time.sleep(backoff ** attempt)
    # Se esgotou retries
    raise Exception("Falha persistente no acesso ao RAG Engine")

def send_to_dlq(event, error_message):
    """
    Envia evento original + erro para a Dead Letter Queue (DLQ).
    """
    try:
        payload = {
            "original_event": event,
            "error": error_message
        }
        sqs_client.send_message(
            QueueUrl=DLQ_URL,
            MessageBody=json.dumps(payload)
        )
        logger.info("Evento enviado para DLQ com sucesso")
    except Exception as e:
        logger.error(f"Falha ao enviar para DLQ: {e}")

def lambda_handler(event, context):
    """
    Handler da Lambda TOOL_RAG_Query
    Integrada com Step Functions TOOLS.
    """

    logger.info(f"Evento recebido: {json.dumps(event)}")

    document_id = event.get("document_id", "rag_000")
    query = event.get("query", "Consulta não definida")

    try:
        # Chama o RAG Engine
        response_text = call_rag_engine(query)

        # Constrói saída
        output = ingest_tool_output(
            tool_name="TOOL_RAG_Query",
            document_id=document_id,
            text=response_text,
            metadata={"tipo": "consulta", "jurisdicao": "BR"}
        )

        logger.info(f"Saída final: {json.dumps(output)}")
        return output

    except Exception as e:
        error_message = str(e)
        logger.error(f"Erro crítico no processamento: {error_message}")
        send_to_dlq(event, error_message)
        return {
            "tool_name": "TOOL_RAG_Query",
            "document_id": document_id,
            "status": "failed",
            "error": error_message
        }
