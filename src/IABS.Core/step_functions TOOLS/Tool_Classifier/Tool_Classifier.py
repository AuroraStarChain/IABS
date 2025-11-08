import json
import boto3
import os
import logging
from botocore.exceptions import ClientError

# Configuração de logs detalhados
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Cliente SQS para envio ao DLQ
sqs = boto3.client("sqs")
DLQ_URL = os.getenv("DLQ_URL", "https://sqs.us-east-1.amazonaws.com/123456789012/TOOL_DLQ")

# Função fictícia de ingestão no Knowledge Base (TOOL_Corpus)
def ingest_tool_output(tool_name: str, document_id: str, text: str, metadata: dict):
    """
    Envia o resultado da TOOL_* para o Corpus (Knowledge Base).
    Aqui simulamos a chamada de IngestKnowledgeBaseDocuments.
    """
    logger.info(f"[INGEST] Iniciando ingestão no KB para {tool_name}, doc={document_id}")
    # Retorno simulado
    return {
        "status": "SUCCESS",
        "tool": tool_name,
        "document_id": document_id,
        "metadata": metadata,
        "text": text
    }

def send_to_dlq(event, error_message: str):
    """
    Envia o evento original para a DLQ com a mensagem de erro.
    """
    try:
        logger.error(f"[DLQ] Enviando evento para DLQ devido a erro: {error_message}")
        sqs.send_message(
            QueueUrl=DLQ_URL,
            MessageBody=json.dumps({
                "original_event": event,
                "error": error_message
            })
        )
    except Exception as e:
        logger.critical(f"[DLQ] Falha ao enviar evento para DLQ: {e}")

def lambda_handler(event, context):
    """
    Lambda TOOL_Classifier
    - Recebe documento e classifica.
    - Integra ao Step Function TOOLS.
    - Em caso de erro, faz retry automático e envia ao DLQ.
    """
    logger.info(f"[START] TOOL_Classifier iniciado. Event recebido: {json.dumps(event)}")

    try:
        # Extrair dados do evento
        document_id = event.get("document_id", "unknown")
        text = event.get("text", "")
        metadata = event.get("metadata", {})

        logger.info(f"[PROCESS] Classificando documento {document_id}")

        # Simulação da classificação (aqui poderia estar um modelo ML real)
        classification = "Petição Inicial" if "Petição" in text else "Outro Documento"
        metadata["classificacao"] = classification

        # Registrar no log
        logger.info(f"[RESULT] Documento classificado como: {classification}")

        # Enviar resultado para o Corpus
        result = ingest_tool_output(
            tool_name="TOOL_Classifier",
            document_id=document_id,
            text=f"Classificação do documento: {classification}",
            metadata=metadata
        )

        logger.info(f"[INGEST] Resultado enviado ao Corpus: {json.dumps(result)}")

        # Retorno esperado pelo Step Function
        return {
            "status": "SUCCESS",
            "document_id": document_id,
            "classification": classification,
            "metadata": metadata
        }

    except ClientError as e:
        # Erros de boto3 (ex: falha em Bedrock, Dynamo, etc.)
        error_message = f"[ERROR] ClientError ao acessar recurso AWS: {str(e)}"
        logger.error(error_message)
        send_to_dlq(event, error_message)
        raise e  # retry automático pelo Step Functions

    except Exception as e:
        # Erros genéricos
        error_message = f"[ERROR] Falha inesperada: {str(e)}"
        logger.error(error_message)
        send_to_dlq(event, error_message)
        raise e  # retry automático
    finally:
        logger.info("[END] TOOL_Classifier finalizado.")    