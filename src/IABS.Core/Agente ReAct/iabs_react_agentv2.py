import boto3
import json
import logging
import os
from botocore.exceptions import ClientError

# Configuração de logs
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Nome da tabela com as configurações de workflows
TABLE_NAME = os.getenv("WORKFLOW_CONFIGS_TABLE", "WorkflowConfigs")

# Clientes AWS
dynamodb = boto3.resource("dynamodb")
sf_client = boto3.client("stepfunctions")
lambda_client = boto3.client("lambda")  # Para invocar TOOL_EscolherASLNegocio

def lambda_handler(event, context):
    """
    Agente ReAct principal do IABS.
    Responsável por orquestrar a escolha e execução do workflow de negócio
    em modo multitenant SaaS.
    """
    try:
        # ---------------------------
        # 1. Extrair parâmetros
        # ---------------------------
        case_id = event.get("CaseID")  # Identificador único do caso
        tenant_id = event.get("TenantID")  # Tenant (ex: TJ-SP)
        process_type = event.get("ProcessType")  # Tipo de processo (Judicial, Adm, Trib)
        metadata = event.get("metadata", {})  # Metadados adicionais
        rules = event.get("PROCESS_TYPE_RULES", {})  # Regras de roteamento do processo

        if not all([case_id, tenant_id, process_type]):
            return {
                "statusCode": 400,
                "body": json.dumps({
                    "error": "Parâmetros obrigatórios ausentes",
                    "required": ["CaseID", "TenantID", "ProcessType"],
                    "received": {k: event.get(k) for k in ["CaseID", "TenantID", "ProcessType"]}
                })
            }

        # ---------------------------
        # 2. Invocar TOOL_EscolherASLNegocio
        # ---------------------------
        logger.info(f"Invocando TOOL_EscolherASLNegocio para {tenant_id}/{process_type} (CaseID={case_id})")

        tool_payload = {
            "CaseID": case_id,
            "TenantID": tenant_id,
            "ProcessType": process_type,
            "metadata": metadata,
            "PROCESS_TYPE_RULES": rules
        }

        response = lambda_client.invoke(
            FunctionName=os.getenv("TOOL_ESCOLHER_ASL_NEGOCIO", "TOOL_EscolherASLNegocio"),
            InvocationType="RequestResponse",
            Payload=json.dumps(tool_payload)
        )

        tool_result = json.loads(response["Payload"].read())

        if "workflow_arn" not in tool_result:
            return {
                "statusCode": 404,
                "body": json.dumps({
                    "error": "Workflow não encontrado",
                    "details": tool_result
                })
            }

        workflow_arn = tool_result["workflow_arn"]
        version = tool_result.get("version", "v1.0.0")
        last_updated = tool_result.get("last_updated", "unknown")

        logger.info(f"Workflow resolvido: {workflow_arn} (versão {version})")

        # ---------------------------
        # 3. Executar o Step Function
        # ---------------------------
        execution_input = {
            "CaseID": case_id,
            "TenantID": tenant_id,
            "ProcessType": process_type,
            "metadata": metadata,
            "workflow_version": version
        }

        sf_client.start_execution(
            stateMachineArn=workflow_arn,
            input=json.dumps(execution_input)
        )

        # ---------------------------
        # 4. Resposta ao chamador
        # ---------------------------
        return {
            "statusCode": 200,
            "body": json.dumps({
                "message": "Workflow iniciado com sucesso",
                "workflow_arn": workflow_arn,
                "version": version,
                "last_updated": last_updated,
                "CaseID": case_id,
                "TenantID": tenant_id
            })
        }

    except ClientError as e:
        logger.error(f"Erro AWS: {str(e)}")
        return {
            "statusCode": 500,
            "body": json.dumps({"error": "Erro AWS", "details": str(e)})
        }
    except Exception as e:
        logger.error(f"Erro interno: {str(e)}")
        return {
            "statusCode": 500,
            "body": json.dumps({"error": "Erro interno", "details": str(e)})
        }
# Fim do arquivo iabs_react_agentv2.py