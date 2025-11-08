import json
import boto3
import uuid
from datetime import datetime
from boto3.dynamodb.conditions import Key

dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table("IABS_Regras")

def lambda_handler(event, context):
    body = json.loads(event.get("body", "{}"))
    action = body.get("action", "apply")

    if action == "create_rule":
        return create_rule(body)
    elif action == "list_rules":
        return list_rules()
    elif action == "apply":
        return apply_rules(body)
    else:
        return response(400, {"error": "Ação inválida"})

def create_rule(body):
    rule_id = str(uuid.uuid4())
    item = {
        "RuleId": rule_id,
        "Scope": body.get("scope", "geral"),
        "Expression": body.get("expression", ""),  # Ex: "valor > 1000"
        "Status": body.get("status", "pendente"),
        "CreatedAt": datetime.utcnow().isoformat()
    }
    table.put_item(Item=item)
    return response(200, {"message": "Regra criada", "rule": item})

def list_rules():
    rules = table.scan().get("Items", [])
    return response(200, {"rules": rules})

def apply_rules(body):
    case_value = body.get("value", 0)
    rules = table.scan().get("Items", [])
    applied = []

    for r in rules:
        try:
            if eval(r["Expression"], {"valor": case_value}):
                applied.append({"rule": r["RuleId"], "status": r["Status"]})
        except Exception as e:
            applied.append({"rule": r["RuleId"], "error": str(e)})

    status_final = "aprovado" if any(r.get("status") == "aprovado" for r in applied) else "pendente"
    return response(200, {"resultado": status_final, "detalhes": applied})

def response(code, body):
    return {"statusCode": code, "body": json.dumps(body)}
