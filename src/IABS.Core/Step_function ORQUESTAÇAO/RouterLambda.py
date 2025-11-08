# parametros: CaseID, TenantID, ProcessType, metadata
import boto3, os, json, logging

logger = logging.getLogger()
logger.setLevel(logging.INFO)

sf_client = boto3.client("stepfunctions")
dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table(os.environ["ROUTING_TABLE"])

def lambda_handler(event, context):
    process_type = event.get("process_type")
    sub_type = event.get("sub_type")
    tenant_id = event.get("tenant_id")
    case_id = event.get("case_id")

    # consulta regra
    resp = table.get_item(Key={"process_type": process_type, "sub_type": sub_type})
    if "Item" not in resp:
        return {"statusCode": 400, "body": f"Rota não configurada para {process_type}/{sub_type}"}

    workflow_arn = resp["Item"]["workflow_stepfunction"]
    logger.info(f"Routing {case_id} ({process_type}/{sub_type}) -> {workflow_arn}")

    # invoca o Step Function
    sf_client.start_execution(
        stateMachineArn=workflow_arn,
        input=json.dumps(event)
    )

    return {
        "statusCode": 200,
        "body": json.dumps({"message": "Workflow iniciado", "workflow": workflow_arn})
    }
