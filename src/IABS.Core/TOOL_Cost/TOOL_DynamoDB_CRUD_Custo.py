import json
import uuid
import boto3
import logging
from botocore.exceptions import ClientError
from datetime import datetime

# Configuração de logs
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Cliente DynamoDB
dynamodb = boto3.resource("dynamodb", region_name="us-east-1")

# Nome da tabela
TABLE_NAME = "CostRecords"
table = dynamodb.Table(TABLE_NAME)


# -------------------------------
# Função: Criar registro de custo
# -------------------------------
def create_cost_record(event: dict):
    """
    Insere um novo registro de custo no DynamoDB.
    O campo RecordID é obrigatório, se não existir será gerado.
    """
    try:
        if "RecordID" not in event:
            event["RecordID"] = str(uuid.uuid4())
        if "CreatedAt" not in event:
            event["CreatedAt"] = datetime.utcnow().isoformat()

        table.put_item(Item=event)

        logger.info(f"Registro inserido: {event['RecordID']}")
        return {"status": "success", "RecordID": event["RecordID"]}

    except ClientError as e:
        logger.error(f"Erro ao inserir registro: {e}")
        return {"status": "error", "message": str(e)}


# -------------------------------
# Função: Ler registro de custo
# -------------------------------
def get_cost_record(record_id: str, tenant_id: str):
    """
    Recupera um registro de custo pelo RecordID e TenantID.
    """
    try:
        response = table.get_item(
            Key={"TenantID": tenant_id, "RecordID": record_id}
        )
        if "Item" in response:
            return {"status": "success", "item": response["Item"]}
        else:
            return {"status": "not_found", "RecordID": record_id}

    except ClientError as e:
        logger.error(f"Erro ao recuperar registro: {e}")
        return {"status": "error", "message": str(e)}


# -------------------------------
# Função: Atualizar registro
# -------------------------------
def update_cost_record(record_id: str, tenant_id: str, updates: dict):
    """
    Atualiza campos de um registro de custo existente.
    """
    try:
        update_expr = "SET " + ", ".join(f"#{k}=:{k}" for k in updates.keys())
        expr_attr_names = {f"#{k}": k for k in updates.keys()}
        expr_attr_values = {f":{k}": v for k, v in updates.items()}

        response = table.update_item(
            Key={"TenantID": tenant_id, "RecordID": record_id},
            UpdateExpression=update_expr,
            ExpressionAttributeNames=expr_attr_names,
            ExpressionAttributeValues=expr_attr_values,
            ReturnValues="UPDATED_NEW",
        )

        return {"status": "success", "updated": response["Attributes"]}

    except ClientError as e:
        logger.error(f"Erro ao atualizar registro: {e}")
        return {"status": "error", "message": str(e)}


# -------------------------------
# Função: Deletar registro
# -------------------------------
def delete_cost_record(record_id: str, tenant_id: str):
    """
    Remove um registro de custo do DynamoDB.
    """
    try:
        table.delete_item(Key={"TenantID": tenant_id, "RecordID": record_id})
        logger.info(f"Registro deletado: {record_id}")
        return {"status": "success", "RecordID": record_id}

    except ClientError as e:
        logger.error(f"Erro ao deletar registro: {e}")
        return {"status": "error", "message": str(e)}


# -------------------------------
# Exemplo de uso local (teste)
# -------------------------------
if __name__ == "__main__":
    # Exemplo de evento de custo
    event = {
        "TenantID": "TJ-SP",
        "RecordID": str(uuid.uuid4()),
        "Scope": "Estadual",
        "Category": "Infraestrutura",
        "Value": 12500.75,
        "Currency": "BRL",
        "Period": "2025-09",
    }

    # Criar
    print(create_cost_record(event))

    # Ler
    print(get_cost_record(event["RecordID"], event["TenantID"]))

    # Atualizar
    print(update_cost_record(event["RecordID"], event["TenantID"], {"Value": 13000.99}))

    # Deletar
    print(delete_cost_record(event["RecordID"], event["TenantID"]))
