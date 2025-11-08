import json
import boto3
import time
from botocore.exceptions import ClientError

# Conexão com DynamoDB para idempotência
dynamodb = boto3.resource("dynamodb")
table_name = "IntegracaoIdempotencia"
table = dynamodb.Table(table_name)

# Conexão com Lambda Tool_Glue Job
lambda_client = boto3.client("lambda")

def check_idempotency(request_id):
    """
    Verifica se o request_id já foi processado.
    Retorna True se já foi processado (evita duplicidade).
    """
    try:
        response = table.get_item(Key={"request_id": request_id})
        return "Item" in response
    except ClientError as e:
        print(f"Erro ao consultar DynamoDB: {e}")
        return False

def record_idempotency(request_id):
    """
    Grava o request_id para marcar como processado.
    """
    try:
        table.put_item(Item={"request_id": request_id, "timestamp": int(time.time())})
    except ClientError as e:
        print(f"Erro ao gravar DynamoDB: {e}")

def call_tool_glue(payload):
    """
    Invoca a Lambda Tool_Glue Job para integração com SIAFI e SIGA.
    """
    try:
        response = lambda_client.invoke(
            FunctionName="Tool_Glue_Job",
            InvocationType="RequestResponse",  # síncrono
            Payload=json.dumps(payload)
        )
        result = json.loads(response['Payload'].read())
        return result
    except ClientError as e:
        raise Exception(f"Erro ao chamar Tool_Glue: {e}")

def lambda_handler(event, context):
    """
    Lambda principal chamada pela Step Function INTEGRACAO.
    """

    request_id = event.get("request_id")
    sistema = event.get("sistema")  # "SIAFI" ou "SIGA"
    dados = event.get("dados")      # Payload para integração

    if not request_id or not sistema or not dados:
        return {"status": "ERRO", "mensagem": "request_id, sistema e dados são obrigatórios."}

    # 1) Verifica idempotência
    if check_idempotency(request_id):
        return {"status": "OK", "mensagem": "Request já processado anteriormente.", "request_id": request_id}

    try:
        # 2) Chama Lambda Tool_Glue Job
        glue_payload = {
            "sistema": sistema,
            "dados": dados
        }
        resultado = call_tool_glue(glue_payload)

        # 3) Registra idempotência
        record_idempotency(request_id)

        # 4) Retorno OK para Step Function
        return {"status": "OK", "request_id": request_id, "resultado": resultado}

    except Exception as e:
        # Retorno de erro para Step Function
        return {"status": "ERRO", "request_id": request_id, "mensagem": str(e)}
    # Processa o documento (função fictícia, implementar conforme necessário)   