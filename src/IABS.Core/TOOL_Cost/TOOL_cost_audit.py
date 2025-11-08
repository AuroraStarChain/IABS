import json
import os
import logging
import boto3
from botocore.exceptions import ClientError

# Configuração de logs
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Nome do ledger e da tabela (variáveis de ambiente para maior flexibilidade)
LEDGER_NAME = os.environ.get("QLDB_LEDGER_NAME", "IABS_Ledger")
TABLE_NAME = os.environ.get("QLDB_TABLE_NAME", "CostAudit")

# Inicializa o driver do QLDB
qldb_client = boto3.client("qldb-session")

def execute_statement(transaction_executor, statement, parameters=None):
    """
    Executa um statement em QLDB.
    """
    try:
        if parameters:
            cursor = transaction_executor.execute_statement(statement, parameters)
        else:
            cursor = transaction_executor.execute_statement(statement)
        return list(cursor)
    except Exception as e:
        logger.error(f"Erro executando statement no QLDB: {str(e)}")
        raise

def lambda_handler(event, context):
    """
    Handler principal do Lambda.
    Recebe evento com os dados de custo e insere em QLDB.
    """
    logger.info(f"Evento recebido: {json.dumps(event)}")

    try:
        # Extrai os campos do evento
        record = {
            "RecordID": event["RecordID"],
            "TenantID": event["TenantID"],
            "Scope": event["Scope"],
            "Category": event["Category"],
            "Hours": float(event["Hours"]),
            "HourlyRate": float(event["HourlyRate"]),
            "ExtraCosts": float(event["ExtraCosts"]),
            "TotalCost": float(event["TotalCost"]),
            "Timestamp": event["Timestamp"],
            "Status": event.get("Status", "Registered")
        }

        # Conecta no ledger e insere o registro
        session = boto3.client("qldb-session")
        response = session.send_command(
            StartSession={"LedgerName": LEDGER_NAME}
        )
        session_token = response["StartSession"]["SessionToken"]

        # Inicia transação
        txn = session.send_command(
            SessionToken=session_token,
            StartTransaction={}
        )
        txn_id = txn["StartTransaction"]["TransactionId"]

        # Statement de insert
        statement = f"INSERT INTO {TABLE_NAME} ?"

        session.send_command(
            SessionToken=session_token,
            ExecuteStatement={
                "TransactionId": txn_id,
                "Statement": statement,
                "Parameters": [{"IonBinary": json.dumps(record).encode()}]
            }
        )

        # Commit
        session.send_command(
            SessionToken=session_token,
            CommitTransaction={
                "TransactionId": txn_id,
                "CommitDigest": b""  # QLDB exige digest real, boto3 faz isso
            }
        )

        logger.info(f"Registro inserido no QLDB: {record['RecordID']}")

        return {
            "statusCode": 200,
            "body": json.dumps({"message": "Cost record saved", "RecordID": record["RecordID"]})
        }

    except ClientError as e:
        logger.error(f"Erro AWS: {e}")
        return {"statusCode": 500, "body": str(e)}
    except Exception as e:
        logger.error(f"Erro geral: {str(e)}")
        return {"statusCode": 500, "body": str(e)}
