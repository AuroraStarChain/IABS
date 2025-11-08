import boto3
import json
import logging
import os
from typing import Dict, Any, Optional
from botocore.exceptions import ClientError, BotoCoreError
from botocore.config import Config
import functools
import time

# Configuração de logs
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Variáveis de ambiente
TABLE_NAME = os.getenv("WORKFLOW_CONFIGS_TABLE", "WorkflowConfigs")
REGION = os.getenv("AWS_REGION", "us-east-1")
CACHE_TTL = int(os.getenv("CACHE_TTL_SECONDS", "300"))  # TTL configurável

# Configuração de retries
boto_config = Config(
    retries={'max_attempts': 3, 'mode': 'standard'}
)

# DynamoDB
dynamodb = boto3.resource("dynamodb", region_name=REGION, config=boto_config)
table = dynamodb.Table(TABLE_NAME)

# Cache em memória
_cache_store: Dict[str, Any] = {}

def cache_with_ttl(func):
    """Decorador de cache simples com TTL em segundos"""
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        key = json.dumps({"args": args, "kwargs": kwargs}, sort_keys=True)
        now = time.time()
        if key in _cache_store:
            value, ts = _cache_store[key]
            if now - ts < CACHE_TTL:
                logger.debug(f"Cache HIT para chave {key}")
                return value
        logger.debug(f"Cache MISS para chave {key}")
        result = func(*args, **kwargs)
        _cache_store[key] = (result, now)
        return result
    return wrapper

@cache_with_ttl
def get_cached_workflow_config(tenant_id: str, process_type: str, sub_type: str) -> Optional[Dict]:
    """Obtém configuração de workflow com fallback hierárquico (Tenant → Global)"""
    hierarchies = [
        {"PK": f"TENANT#{tenant_id}", "SK": f"PROCESSO#{process_type}#SUBTIPO#{sub_type}"},
        {"PK": f"TENANT#{tenant_id}", "SK": f"PROCESSO#{process_type}#SUBTIPO#DEFAULT"},
        {"PK": "GLOBAL", "SK": f"PROCESSO#{process_type}#SUBTIPO#{sub_type}"},
        {"PK": "GLOBAL", "SK": f"PROCESSO#{process_type}#SUBTIPO#DEFAULT"}
    ]

    for hierarchy in hierarchies:
        try:
            response = table.get_item(Key=hierarchy)
            if "Item" in response and "workflow_arn" in response["Item"]:
                logger.info(f"Config encontrada em {hierarchy['PK']} -> {hierarchy['SK']}")
                return response["Item"]
        except (ClientError, BotoCoreError) as e:
            logger.error(f"Erro ao acessar DynamoDB {hierarchy}: {str(e)}")
            continue

    return None

def lambda_handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    """
    Lambda principal: faz lookup de workflow configurado 
    com base em CaseID, TenantID, ProcessType, metadata e PROCESS_TYPE_RULES.
    """
    try:
        case_id = event.get("case_id")
        tenant_id = event.get("tenant_id")
        process_type = event.get("process_type")
        metadata = event.get("metadata", {})
        rules = event.get("process_type_rules", {})

        # Resolve sub_type a partir das regras e metadata
        sub_type = None
        if rules and isinstance(rules, dict):
            for k, v in rules.items():
                if metadata.get(k) == v:
                    sub_type = v
                    break
        if not sub_type:
            sub_type = "DEFAULT"

        logger.info(f"[{tenant_id}] Lookup workflow para CaseID={case_id}, {process_type}/{sub_type}")

        # Busca configuração com cache
        config = get_cached_workflow_config(tenant_id, process_type, sub_type)

        if config:
            logger.info(f"[{tenant_id}] Workflow encontrado: {config['workflow_arn']}")
            return {
                "statusCode": 200,
                "case_id": case_id,
                "workflow_stepfunction": config["workflow_arn"],
                "config_source": config["PK"],  # indica se veio do Tenant ou Global
                "version": config.get("version", "N/A"),
                "last_updated": config.get("last_updated", "N/A"),
                "resolved_sub_type": sub_type
            }
        else:
            logger.warning(f"[{tenant_id}] Nenhum workflow encontrado para {process_type}/{sub_type}")
            return {
                "statusCode": 404,
                "case_id": case_id,
                "error": "Nenhum workflow configurado",
                "tenant_id": tenant_id,
                "process_type": process_type,
                "sub_type": sub_type
            }

    except Exception as e:
        logger.error(f"Erro inesperado: {str(e)}")
        return {
            "statusCode": 500,
            "error": "Erro interno",
            "details": str(e),
            "request_id": getattr(context, "aws_request_id", None)
        }
