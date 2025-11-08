aimport json
import logging
import random
import boto3
from botocore.exceptions import ClientError
from datetime import datetime

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# DynamoDB clients
dynamodb = boto3.resource('dynamodb')
kb_table = dynamodb.Table('KnowledgeBaseDocuments')
dlq_table = dynamodb.Table('ToolDLQ')
monitor_table = dynamodb.Table('ToolBulkMonitor')  # Nova tabela para monitoramento

def ingest_tool_output(tool_name, document_id, text, metadata):
    """
    Grava resultado da ferramenta na KB.
    """
    item = {
        "ToolName": tool_name,
        "DocumentID": document_id,
        "Text": text,
        "Metadata": metadata
    }
    try:
        kb_table.put_item(Item=item)
        logger.info(f"Ingest feito com sucesso: {document_id}")
    except ClientError as e:
        logger.error(f"Falha ao ingestar {document_id}: {str(e)}")

def send_to_dlq(process_id, event, error_message):
    """
    Envia registro para DLQ em caso de falha persistente.
    """
    try:
        item = {
            "ProcessID": process_id,
            "Event": json.dumps(event),
            "ErrorMessage": error_message,
            "Timestamp": datetime.utcnow().isoformat()
        }
        dlq_table.put_item(Item=item)
        logger.warning(f"Processo {process_id} enviado para DLQ")
    except ClientError as e:
        logger.error(f"Erro ao enviar para DLQ {process_id}: {str(e)}")

def update_monitor_table(batch_id, process_id, status, message=None):
    """
    Atualiza tabela de monitoramento centralizada.
    """
    try:
        item = {
            "BatchID": batch_id,
            "ProcessID": process_id,
            "Status": status,
            "Message": message or "",
            "Timestamp": datetime.utcnow().isoformat()
        }
        monitor_table.put_item(Item=item)
        logger.info(f"Monitor atualizado: Batch {batch_id}, Processo {process_id}, Status {status}")
    except ClientError as e:
        logger.error(f"Erro ao atualizar monitor: {str(e)}")

def simulate_pje_request(process_id):
    """
    Simula integração com PJE.
    20% de chance de falha de acesso.
    """
    if random.random() < 0.2:
        raise PermissionError("Falha de acesso ao PJE: token inválido")
    return {
        "process_id": process_id,
        "status": "success",
        "message": f"Processo {process_id} consultado com sucesso",
        "details": {
            "partes": ["Parte A", "Parte B"],
            "ultimo_movimento": "Despacho concluído"
        }
    }

def process_single(batch_id, process_id):
    """
    Processa um único process_id com retry, DLQ e monitoramento.
    """
    max_retries = 3
    attempt = 0
    while attempt < max_retries:
        attempt += 1
        try:
            result = simulate_pje_request(process_id)
            ingest_tool_output(
                tool_name="TOOL_PJE_Adapter",
                document_id=f"pje_{process_id}",
                text=f"Protocolo SEI nº 123456 integrado ao PJE.",
                metadata={"tipo": "processo", "sistema": "PJE"}
            )
            update_monitor_table(batch_id, process_id, "success")
            logger.info(f"Processo {process_id} processado com sucesso na tentativa {attempt}")
            return {"process_id": process_id, "status": "success", "details": result}
        except PermissionError as e:
            logger.warning(f"Tentativa {attempt} do processo {process_id} falhou: {str(e)}")
            if attempt == max_retries:
                send_to_dlq(process_id, {"process_id": process_id}, str(e))
                update_monitor_table(batch_id, process_id, "error", str(e))
                return {"process_id": process_id, "status": "error", "message": str(e)}
        except Exception as e:
            logger.error(f"Erro inesperado no processo {process_id}: {str(e)}")
            send_to_dlq(process_id, {"process_id": process_id}, str(e))
            update_monitor_table(batch_id, process_id, "error", str(e))
            return {"process_id": process_id, "status": "error", "message": str(e)}

def lambda_handler(event, context):
    """
    Lambda Tool_PJE_Adapter Bulk com monitoramento centralizado.
    """
    logger.info(f"Evento recebido: {json.dumps(event)}")
    batch_id = event.get("batch_id", datetime.utcnow().isoformat())
    process_ids = event.get("process_ids", [])
    
    if not process_ids:
        msg = "Nenhum process_id fornecido"
        logger.error(msg)
        return {"status": "error", "message": msg}

    results = []
    for pid in process_ids:
        results.append(process_single(batch_id, pid))

    # Retorna resumo do batch
    batch_status = "success" if all(r["status"] == "success" for r in results) else "partial_error"
    return {
        "batch_id": batch_id,
        "batch_status": batch_status,
        "results": results
    }
