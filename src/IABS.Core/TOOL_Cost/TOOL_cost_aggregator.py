import boto3
import os
import uuid
import datetime
import logging
from decimal import Decimal
from boto3.dynamodb.conditions import Key

# Configuração de logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Recursos AWS
dynamodb = boto3.resource("dynamodb")
qldb = boto3.client("qldb-session")
qldb_ledger = os.environ.get("QLDB_LEDGER", "IABS_AUDIT_LEDGER")

# Tabelas DynamoDB
cost_table = dynamodb.Table(os.environ.get("COST_TABLE", "IABS_CostAggregator"))

# Função auxiliar para conversão segura de floats
def to_decimal(val):
    if isinstance(val, float):
        return Decimal(str(val))
    return val

# Função principal
def lambda_handler(event, context):
    """
    Aggregates operational/institutional costs by scope (federal, state, municipal)
    and by TenantID in a Multitenant SaaS model.
    
    Event expected:
    {
        "tenant_id": "TJ-SP",
        "scope": "Estadual",   # ["Federacao", "Estadual", "Municipal"]
        "category": "HITL",    # Ex: HITL, Infra, Storage, API Calls, Licenciamento
        "hours": 10,
        "hourly_rate": 120.5,
        "extra_costs": 500.0
    }
    """

    try:
        tenant_id = event["tenant_id"]
        scope = event["scope"]
        category = event["category"]
        hours = to_decimal(event.get("hours", 0))
        hourly_rate = to_decimal(event.get("hourly_rate", 0))
        extra_costs = to_decimal(event.get("extra_costs", 0))

        # Cálculo de custo
        total_cost = (hours * hourly_rate) + extra_costs

        # Registro único
        record_id = str(uuid.uuid4())
        timestamp = datetime.datetime.utcnow().isoformat()

        # Grava no DynamoDB
        cost_item = {
            "RecordID": record_id,
            "TenantID": tenant_id,
            "Scope": scope,
            "Category": category,
            "Hours": hours,
            "HourlyRate": hourly_rate,
            "ExtraCosts": extra_costs,
            "TotalCost": total_cost,
            "Timestamp": timestamp,
            "Status": "Registered"
        }

        cost_table.put_item(Item=cost_item)
        logger.info(f"Cost record stored in DynamoDB: {cost_item}")

        # Grava no QLDB para auditoria
        qldb.start_session(LedgerName=qldb_ledger)
        qldb.start_transaction(SessionToken="session-token")
        qldb.execute_statement(
            SessionToken="session-token",
            Statement="INSERT INTO CostAudit ?",
            Parameters=[{"RecordID": {"stringValue": record_id},
                         "TenantID": {"stringValue": tenant_id},
                         "Scope": {"stringValue": scope},
                         "Category": {"stringValue": category},
                         "TotalCost": {"numberValue": str(total_cost)},
                         "Timestamp": {"stringValue": timestamp}}]
        )
        qldb.commit_transaction(SessionToken="session-token", TransactionId="tx-id")
        logger.info("Cost record stored in QLDB for immutability.")

        return {
            "statusCode": 200,
            "body": {
                "message": "Cost aggregated successfully",
                "record_id": record_id,
                "tenant_id": tenant_id,
                "scope": scope,
                "total_cost": float(total_cost)
            }
        }

    except Exception as e:
        logger.error(f"Error in TOOL_CostAggregator: {str(e)}")
        return {"statusCode": 500, "body": str(e)}
