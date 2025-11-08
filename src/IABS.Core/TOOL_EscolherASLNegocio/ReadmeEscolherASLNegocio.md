Principais melhorias aplicadas:

Removido trecho incorreto de execução Step Function (responsabilidade é do iabs_react_agent).

Cache TTL configurável via variável de ambiente (CACHE_TTL_SECONDS).

Chave de cache estável com json.dumps(sort_keys=True) (antes podia variar).

Tratamento de erros ampliado para ClientError e BotoCoreError.

Logs mais claros (HIT/MISS de cache, origem da configuração, warnings em parâmetros ausentes).

Multi-tenant isolado + fallback global garantido com hierarquia de lookup.



Schema recomendado do DynamoDB para a tabela WorkflowConfigs que suporta o EscolherASLNegocio.py no modelo Multi-tenant SaaS com fallback global:

📌 Definição da Tabela DynamoDB
import boto3
from botocore.exceptions import ClientError

dynamodb = boto3.client("dynamodb", region_name="us-east-1")

def create_workflow_configs_table():
    try:
        dynamodb.create_table(
            TableName="WorkflowConfigs",
            KeySchema=[
                {"AttributeName": "PK", "KeyType": "HASH"},  # Tenant ou GLOBAL
                {"AttributeName": "SK", "KeyType": "RANGE"} # Processo + Subtipo
            ],
            AttributeDefinitions=[
                {"AttributeName": "PK", "AttributeType": "S"},
                {"AttributeName": "SK", "AttributeType": "S"}
            ],
            BillingMode="PAY_PER_REQUEST",  # Escalável sem precisar provisionar RCU/WCU
            Tags=[
                {"Key": "Project", "Value": "IABS"},
                {"Key": "Environment", "Value": "Production"}
            ]
        )
        print("Tabela WorkflowConfigs criada com sucesso.")
    except ClientError as e:
        if e.response["Error"]["Code"] == "ResourceInUseException":
            print("Tabela já existe.")
        else:
            raise

📌 Exemplo de Registros
Workflow específico para TJ-SP → Judicial → Petição Inicial
{
  "PK": "TENANT#TJ-SP",
  "SK": "PROCESSO#JUDICIAL#SUBTIPO#PETICAO_INICIAL",
  "workflow_arn": "arn:aws:states:us-east-1:123456789012:stateMachine:TJSP_Judicial_PeticaoInicial",
  "version": "1.0.0",
  "last_updated": "2025-09-18T12:00:00Z"
}

Workflow default para Judicial no TJ-SP
{
  "PK": "TENANT#TJ-SP",
  "SK": "PROCESSO#JUDICIAL#SUBTIPO#DEFAULT",
  "workflow_arn": "arn:aws:states:us-east-1:123456789012:stateMachine:TJSP_Judicial_Default",
  "version": "1.0.1",
  "last_updated": "2025-09-17T10:00:00Z"
}

Workflow global para Administrativo → Contrato
{
  "PK": "GLOBAL",
  "SK": "PROCESSO#ADMINISTRATIVO#SUBTIPO#CONTRATO",
  "workflow_arn": "arn:aws:states:us-east-1:123456789012:stateMachine:Global_Admin_Contrato",
  "version": "2.1.0",
  "last_updated": "2025-09-15T09:00:00Z"
}

Workflow global default para Tributário
{
  "PK": "GLOBAL",
  "SK": "PROCESSO#TRIBUTARIO#SUBTIPO#DEFAULT",
  "workflow_arn": "arn:aws:states:us-east-1:123456789012:stateMachine:Global_Tributario_Default",
  "version": "2.0.0",
  "last_updated": "2025-09-14T08:00:00Z"
}

📌 Padrão de Hierarquia (como o código faz o lookup)

Primeiro tenta no Tenant específico (TJ-SP, TRF-1, etc.) → subtipo exato

Depois Tenant específico → subtipo DEFAULT

Depois Global → subtipo exato

Por último Global → subtipo DEFAULT


Alterações principais:

Agora recebe os parâmetros enviados pelo iabs_react_agent.py (CaseID, TenantID, ProcessType, metadata, PROCESS_TYPE_RULES).

O sub_type não é mais fixo no evento → ele é derivado dinamicamente a partir de metadata + rules.

Retorno enriquecido com case_id e resolved_sub_type para rastreabilidade.

Continua usando cache com TTL + fallback Tenant → Global