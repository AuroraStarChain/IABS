import boto3
import os
import logging
from botocore.exceptions import ClientError
from datetime import datetime
from typing import Dict, Any, Optional

# Configuração de logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Nome da tabela DynamoDB
TABLE_NAME = os.getenv("COST_TABLE", "CostRecords")

# Cliente DynamoDB
dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table(TABLE_NAME)


def put_cost_record(record: Dict[str, Any]) -> bool:
    """
    Insere ou atualiza um registro de custo no DynamoDB.
    Espera o schema:
    {
      "RecordID": "uuid",
      "TenantID": "TJ-SP",
      "Scope": "Estadual",
      "Category": "HITL",
      "Hours": 15,
      "HourlyRate": 120.5,
      "ExtraCosts": 300.0,
      "TotalCost": 2107.5,
      "Period": "2025-09",
      "Timestamp": "2025-09-16T13:15:30Z",
      "Status": "Registered"
    }
    """
    try:
        logger.info(f"Salvando registro de custo: {record}")
        table.put_item(Item=record)
        return True
    except ClientError as e:
        logger.error(f"Erro ao salvar no DynamoDB: {e}")
        return False


def get_cost_record(tenant_id: str, record_id: str) -> Optional[Dict[str, Any]]:
    """
    Recupera um registro de custo pelo TenantID + RecordID
    """
    try:
        response = table.get_item(
            Key={
                "TenantID": tenant_id,
                "RecordID": record_id
            }
        )
        return response.get("Item")
    except ClientError as e:
        logger.error(f"Erro ao recuperar registro: {e}")
        return None


def query_costs_by_period(tenant_id: str, period: str) -> list:
    """
    Consulta custos de um TenantID em determinado período (YYYY-MM)
    usando o GSI PeriodIndex.
    """
    try:
        response = table.query(
            IndexName="PeriodIndex",
            KeyConditionExpression="TenantID = :tenant AND Period = :p",
            ExpressionAttributeValues={
                ":tenant": tenant_id,
                ":p": period
            }
        )
        return response.get("Items", [])
    except ClientError as e:
        logger.error(f"Erro ao consultar custos por período: {e}")
        return []


def delete_cost_record(tenant_id: str, record_id: str) -> bool:
    """
    Remove um registro de custo pelo TenantID + RecordID
    """
    try:
        table.delete_item(
            Key={
                "TenantID": tenant_id,
                "RecordID": record_id
            }
        )
        return True
    except ClientError as e:
        logger.error(f"Erro ao deletar registro: {e}")
        return False


# Lambda handler genérico para eventos EventBridge ou API Gateway
def lambda_handler(event, context):
    """
    Exemplo de integração via evento:
    event = {
        "action": "put|get|query|delete",
        "payload": { ... }
    }
    """
    action = event.get("action")
    payload = event.get("payload", {})

    if action == "put":
        success = put_cost_record(payload)
        return {"status": "ok" if success else "error"}

    elif action == "get":
        item = get_cost_record(payload["TenantID"], payload["RecordID"])
        return {"status": "ok", "item": item}

    elif action == "query":
        items = query_costs_by_period(payload["TenantID"], payload["Period"])
        return {"status": "ok", "items": items}

    elif action == "delete":
        success = delete_cost_record(payload["TenantID"], payload["RecordID"])
        return {"status": "ok" if success else "error"}

    else:
        return {"status": "error", "message": "Ação inválida"}
