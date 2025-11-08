import json
import logging
import random
import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Inicializa cliente DynamoDB para DLQ (caso use tabela para registro de falhas)
dynamodb = boto3.resource('dynamodb')
dlq_table_name = 'ToolDLQ'
dlq_table = dynamodb.Table(dlq_table_name)

# Função simulada de ingest de resultados
def ingest_tool_output(tool_name, document_id, text, metadata):
    """
    Função que grava o output da ferramenta na KB.
    """
    kb_table_name = 'KnowledgeBaseDocuments'
    kb_table = dynamodb.Table(kb_table_name)
    item = {
        "ToolName": tool_name,
        "DocumentID": document_id,
        "Text": text,
        "Metadata": metadata
    }
    try:
        kb_table.put_item(Item=item)
        logger.info(f"Ingest feito com sucesso para {tool_name}, doc {document_id}")
    except ClientError as e:
        logger.error(f"Falha ao ingestar: {str(e)}")

# Simula chamada ao PJE
def simulate_pje_request(process_id):
    """
    Simula integração com PJE.
    Retorna sucesso ou gera PermissionError para falha de acesso.
    """
    # 20% de chance de erro de acesso
    if random.random() < 0.2:
        raise PermissionError("Falha de acesso ao PJE: token inválido")
    # Resposta simulada
    return {
        "process_id": process_id,
        "status": "success",
        "message": f"Processo {process_id} consultado com sucesso",
        "details": {
            "partes": ["Parte A", "Parte B"],
            "ultimo_movimento": "Despacho concluído"
        }
    }

def send_to_dlq(event, error_message):
    """
    Envia registro para DLQ em caso de falha persistente
    """
    try:
        item = {
            "Event": json.dumps(event),
            "ErrorMessage": error_message
        }
        dlq_table.put_item(Item=item)
        logger.warning("Evento enviado para DLQ")
    except ClientError as e:
        logger.error(f"Falha ao enviar para DLQ: {str(e)}")

def lambda_handler(event, context):
    """
    Lambda Tool_PJE_Adapter com:
    - Logs detalhados
    - Retries automáticos
    - DLQ
    - Ingest do resultado
    """
    logger.info(f"Evento recebido: {json.dumps(event)}")
    
    process_id = event.get("process_id")
    if not process_id:
        msg = "process_id é obrigatório"
        logger.error(msg)
        send_to_dlq(event, msg)
        return {"status": "error", "message": msg}
    
    max_retries = 3
    attempt = 0
    while attempt < max_retries:
        attempt += 1
        try:
            result = simulate_pje_request(process_id)
            # Chamada de ingest antes de retornar
            ingest_tool_output(
                tool_name="TOOL_PJE_Adapter",
                document_id=f"pje_{process_id}",
                text=f"Protocolo SEI nº 123456 integrado ao PJE.",
                metadata={"tipo": "processo", "sistema": "PJE"}
            )
            logger.info(f"Processo {process_id} processado com sucesso na tentativa {attempt}")
            return result
        except PermissionError as e:
            logger.warning(f"Tentativa {attempt} falhou: {str(e)}")
            if attempt == max_retries:
                send_to_dlq(event, str(e))
                return {"status": "error", "message": str(e)}
        except Exception as e:
            logger.error(f"Erro inesperado na tentativa {attempt}: {str(e)}")
            send_to_dlq(event, str(e))
            return {"status": "error", "message": f"Erro inesperado: {str(e)}"}
    