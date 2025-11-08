import boto3
import os
import logging
from datetime import datetime

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Variáveis de ambiente (ou default)
ROUTING_TABLE = os.getenv("ROUTING_TABLE", "IABS_Routing")
WORKFLOWS_TABLE = os.getenv("WORKFLOWS_TABLE", "IABS_Workflows")

dynamodb = boto3.resource("dynamodb")
routing_table = dynamodb.Table(ROUTING_TABLE)
workflows_table = dynamodb.Table(WORKFLOWS_TABLE)

# Dados de seed para a tabela de Roteamento (Routing)
routing_seed = [
    {
        "PK": "TENANT#TJ-SP",
        "SK": "PROCESSO#Judicial",
        "lambda_target": "EscolherASLNegocio",
        "description": "Processos judiciais do TJ-SP"
    },
    {
        "PK": "TENANT#TJ-SP",
        "SK": "PROCESSO#Administrativo",
        "lambda_target": "EscolherASLNegocio",
        "description": "Processos administrativos do TJ-SP"
    },
    {
        "PK": "TENANT#TJ-SP",
        "SK": "PROCESSO#Tributario",
        "lambda_target": "EscolherASLNegocio",
        "description": "Processos tributários do TJ-SP"
    },
    {
        "PK": "GLOBAL",
        "SK": "PROCESSO#Default",
        "lambda_target": "EscolherASLNegocio",
        "description": "Roteamento global padrão"
    }
]

# Dados de seed para a tabela de Workflows (ARNs reais)
workflow_seed = [
    {
        "PK": "TENANT#TJ-SP",
        "SK": "PROCESSO#Judicial#SUBTIPO#Default",
        "workflow_arn": "arn:aws:states:us-east-1:123456789012:stateMachine:TJSP_Judicial_Workflow",
        "version": "1.0",
        "last_updated": datetime.utcnow().isoformat()
    },
    {
        "PK": "TENANT#TJ-SP",
        "SK": "PROCESSO#Administrativo#SUBTIPO#Default",
        "workflow_arn": "arn:aws:states:us-east-1:123456789012:stateMachine:TJSP_Administrativo_Workflow",
        "version": "1.0",
        "last_updated": datetime.utcnow().isoformat()
    },
    {
        "PK": "TENANT#TJ-SP",
        "SK": "PROCESSO#Tributario#SUBTIPO#Default",
        "workflow_arn": "arn:aws:states:us-east-1:123456789012:stateMachine:TJSP_Tributario_Workflow",
        "version": "1.0",
        "last_updated": datetime.utcnow().isoformat()
    },
    {
        "PK": "GLOBAL",
        "SK": "PROCESSO#Default#SUBTIPO#Default",
        "workflow_arn": "arn:aws:states:us-east-1:123456789012:stateMachine:Global_Default_Workflow",
        "version": "1.0",
        "last_updated": datetime.utcnow().isoformat()
    }
]

def seed_table(table, items, name):
    """Insere seeds em uma tabela DynamoDB"""
    for item in items:
        try:
            table.put_item(Item=item)
            logger.info(f"✅ Inserido em {name}: {item['PK']} -> {item['SK']}")
        except Exception as e:
            logger.error(f"❌ Erro ao inserir {item} em {name}: {str(e)}")

def lambda_handler(event, context):
    """Lambda que popula as tabelas de Routing e Workflows"""
    logger.info("🚀 Iniciando Seed das tabelas IABS...")

    seed_table(routing_table, routing_seed, ROUTING_TABLE)
    seed_table(workflows_table, workflow_seed, WORKFLOWS_TABLE)

    return {
        "statusCode": 200,
        "message": "Seed inicial concluído",
        "routing_count": len(routing_seed),
        "workflows_count": len(workflow_seed)
    }
   