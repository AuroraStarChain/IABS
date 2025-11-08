import os
import json
import uuid
from datetime import datetime

import boto3
from pyqldb.driver.qldb_driver import QldbDriver

LEDGER_NAME = os.getenv("LEDGER_NAME", "TrackLedger")
TABLE_NAME = os.getenv("TABLE_NAME", "TraceLog")
OFFLINE_MODE = os.getenv("OFFLINE_MODE", "false").lower() == "true"
LOCAL_FILE = "trace_log_local.json"

if not OFFLINE_MODE:
    qldb_client = boto3.client("qldb")
    driver = QldbDriver(ledger_name=LEDGER_NAME)


def ensure_ledger_and_table():
    if OFFLINE_MODE:
        if not os.path.exists(LOCAL_FILE):
            with open(LOCAL_FILE, "w") as f:
                json.dump([], f)
        return

    # Ledger
    ledgers = qldb_client.list_ledgers()["Ledgers"]
    if not any(l["Name"] == LEDGER_NAME for l in ledgers):
        print(f"Ledger {LEDGER_NAME} não existe. Criando...")
        qldb_client.create_ledger(Name=LEDGER_NAME, PermissionsMode="ALLOW_ALL")
        waiter = qldb_client.get_waiter("ledger_active")
        waiter.wait(Name=LEDGER_NAME)

    # Tabela
    def create_table(txn):
        tables = [t["name"] for t in txn.execute_statement("SELECT name FROM information_schema.user_tables")]
        if TABLE_NAME not in tables:
            print(f"Tabela {TABLE_NAME} não existe. Criando...")
            txn.execute_statement(f"CREATE TABLE {TABLE_NAME}")

    driver.execute_lambda(create_table)


def insert_trace(actor, operation, details):
    trace_id = str(uuid.uuid4())
    timestamp = datetime.utcnow().isoformat() + "Z"
    record = {
        "trace_id": trace_id,
        "actor": actor,
        "operation": operation,
        "details": details,
        "timestamp": timestamp
    }

    if OFFLINE_MODE:
        with open(LOCAL_FILE, "r+") as f:
            data = json.load(f)
            data.append(record)
            f.seek(0)
            json.dump(data, f, indent=2)
        return record

    def insert_op(txn):
        txn.execute_statement(f"INSERT INTO {TABLE_NAME} ?", record)

    driver.execute_lambda(insert_op)
    return record


def query_trace(trace_id):
    if OFFLINE_MODE:
        with open(LOCAL_FILE, "r") as f:
            return [rec for rec in json.load(f) if rec["trace_id"] == trace_id]

    def query_op(txn):
        return list(txn.execute_statement(f"SELECT * FROM {TABLE_NAME} WHERE trace_id = ?", trace_id))

    return driver.execute_lambda(query_op)


def update_trace(trace_id, updates):
    if OFFLINE_MODE:
        with open(LOCAL_FILE, "r+") as f:
            data = json.load(f)
            for rec in data:
                if rec["trace_id"] == trace_id:
                    rec.update(updates)
            f.seek(0)
            json.dump(data, f, indent=2)
        return True

    def update_op(txn):
        set_str = ", ".join(f"{k} = ?" for k in updates.keys())
        txn.execute_statement(f"UPDATE {TABLE_NAME} SET {set_str} WHERE trace_id = ?", *updates.values(), trace_id)

    driver.execute_lambda(update_op)
    return True


def delete_trace(trace_id):
    if OFFLINE_MODE:
        with open(LOCAL_FILE, "r+") as f:
            data = [rec for rec in json.load(f) if rec["trace_id"] != trace_id]
            f.seek(0)
            json.dump(data, f, indent=2)
            f.truncate()
        return True

    def delete_op(txn):
        txn.execute_statement(f"DELETE FROM {TABLE_NAME} WHERE trace_id = ?", trace_id)

    driver.execute_lambda(delete_op)
    return True


def lambda_handler(event, context):
    ensure_ledger_and_table()

    action = event.get("action")
    if action == "insert":
        resp = insert_trace(event["actor"], event["operation"], event["details"])
    elif action == "query":
        resp = query_trace(event["trace_id"])
    elif action == "update":
        resp = update_trace(event["trace_id"], event["updates"])
    elif action == "delete":
        resp = delete_trace(event["trace_id"])
    else:
        return {"statusCode": 400, "body": json.dumps({"error": "Ação inválida"})}

    return {"statusCode": 200, "body": json.dumps(resp)}
