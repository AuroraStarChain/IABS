import logging
import time
import uuid
import hashlib
from datetime import datetime
from pyqldb.driver.qldb_driver import QldbDriver
import boto3
from botocore.exceptions import ClientError

# ----------------------------
# Configuração de logs
# ----------------------------
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("qldb-init-test")

LEDGER_NAME = "IABS_Ledger"
TABLE_NAME = "OCR_Audit"
REGION = "sa-east-1"

# ----------------------------
# 1. Criar ledger (se não existir)
# ----------------------------
def create_ledger():
    client = boto3.client("qldb", region_name=REGION)
    try:
        client.create_ledger(
            Name=LEDGER_NAME,
            PermissionsMode="ALLOW_ALL"  # em produção use STANDARD
        )
        logger.info(f"Ledger {LEDGER_NAME} criado.")
    except ClientError as e:
        if e.response["Error"]["Code"] == "ResourceAlreadyExistsException":
            logger.info(f"Ledger {LEDGER_NAME} já existe.")
        else:
            raise

# ----------------------------
# 2. Esperar até ledger estar ativo
# ----------------------------
def wait_for_active():
    client = boto3.client("qldb", region_name=REGION)
    while True:
        desc = client.describe_ledger(Name=LEDGER_NAME)
        state = desc["Ledger"]["State"]
        logger.info(f"Estado do ledger: {state}")
        if state == "ACTIVE":
            break
        time.sleep(5)

# ----------------------------
# 3. Criar tabela e índice
# ----------------------------
def create_table_and_index():
    driver = QldbDriver(ledger_name=LEDGER_NAME, region_name=REGION)
    def executor(txn):
        try:
            txn.execute_statement(f"CREATE TABLE {TABLE_NAME}")
            txn.execute_statement(f"CREATE INDEX ON {TABLE_NAME} (ExecutionID)")
            logger.info(f"Tabela {TABLE_NAME} criada com índice em ExecutionID.")
        except Exception as e:
            if "already exists" in str(e):
                logger.info(f"Tabela {TABLE_NAME} já existe.")
            else:
                raise
    driver.execute_lambda(executor)

# ----------------------------
# 4. Inserir registros de teste PROCESS_START e PROCESS_END
# ----------------------------
def insert_test_records():
    driver = QldbDriver(ledger_name=LEDGER_NAME, region_name=REGION)

    execution_id = str(uuid.uuid4())
    id_tenant = "TJ-SP"
    id_case = "CASE-001"
    id_document = "doc-789"
    timestamp_start = int(time.time())
    timestamp_end = timestamp_start + 5  # simula 5 segundos de processamento

    original_s3_uri = f"s3://iabs-originals/{id_tenant}/{id_case}/file.pdf"
    ocr_s3_uri = f"s3://iabs-s3doccru/{id_tenant}/{id_case}/{id_document}/ocrizado.txt"

    # hash SHA256 do OCR (dummy)
    hash_ocr = hashlib.sha256(b"dummy ocr content").hexdigest()

    def executor(txn):
        # PROCESS_START
        txn.execute_statement(
            f"""
            INSERT INTO {TABLE_NAME} ? 
            """,
            {
                "ExecutionID": execution_id,
                "Action": "PROCESS_START",
                "IDTenant": id_tenant,
                "IDCase": id_case,
                "IDDocument": id_document,
                "Status": "STARTED",
                "S3Uri": original_s3_uri,
                "Timestamp": timestamp_start
            }
        )
        logger.info("Registro PROCESS_START inserido.")

        # PROCESS_END
        txn.execute_statement(
            f"""
            INSERT INTO {TABLE_NAME} ? 
            """,
            {
                "ExecutionID": execution_id,
                "Action": "PROCESS_END",
                "IDTenant": id_tenant,
                "IDCase": id_case,
                "IDDocument": id_document,
                "Status": "SUCCESS",
                "S3Uri": ocr_s3_uri,
                "Timestamp": timestamp_end,
                "Hash": hash_ocr
            }
        )
        logger.info("Registro PROCESS_END inserido.")

    driver.execute_lambda(executor)
    logger.info(f"Execução de teste concluída: ExecutionID={execution_id}")

# ----------------------------
# Main
# ----------------------------
if __name__ == "__main__":
    create_ledger()
    wait_for_active()
    create_table_and_index()
    insert_test_records()
    logger.info("QLDB inicializado e registro de teste inserido com sucesso.")
