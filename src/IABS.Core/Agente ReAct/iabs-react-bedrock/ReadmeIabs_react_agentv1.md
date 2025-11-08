Documentação da Estrutura da Tabela
Esquema da Tabela WorkflowConfigs
PK (Partition Key): Identificador do tenant ou configuração global

TENANT#<tenant_id>: Configurações específicas do tenant

GLOBAL: Configurações globais

SK (Sort Key): Identificador da configuração + versionamento

PROCESSO#<process_type>#SUBTIPO#<sub_type>#<version>: Versão específica

PROCESSO#<process_type>#SUBTIPO#<sub_type>#ACTIVE: Versão ativa

PROCESSO#<process_type>#SUBTIPO#DEFAULT: Subtipo padrão

Índices Globais (GSI)
ProcessTypeIndex: Busca por tipo de processo

Chave: process_type (HASH)

TenantIndex: Lista todas as configurações de um tenant

Chave: tenant_id (HASH), created_at (RANGE)

VersionStatusIndex: Busca por status de versão

Chave: version_status (HASH), created_at (RANGE)

Campos Principais
workflow_arn: ARN do Step Function

version: Versão da configuração (formato vX.Y.Z)

config_hash: Hash do conteúdo para controle de mudanças

version_status: Status da versão (VERSION, ACTIVE)

tenant_id: ID do tenant

process_type: Tipo de processo

sub_type: Subtipo do processo

created_at: Timestamp de criação

updated_at: Timestamp de atualização

Configuração de Ambiente
Variáveis de ambiente recomendadas:

bash
WORKFLOW_CONFIGS_TABLE="WorkflowConfigs"
AWS_REGION="us-east-1"
ENVIRONMENT="prod"
ENABLE_CACHE="true"
CACHE_TTL="300"
ADMIN_TENANTS="admin-tenant,support-tenant"
Esta implementação fornece um sistema multitenant robusto com todas as considerações de segurança, performance, versionamento e monitoramento implementadas.

resuma a funcao do codigo
Resumo da Função do Código Multitenant SaaS
Função Principal
O código implementa um sistema de configuração de workflows multitenant que atua como um roteador inteligente para AWS Step Functions, selecionando automaticamente o ARN correto com base no tenant, tipo de processo e subtipo.

Funcionalidades Principais
1. Roteamento de Workflows
Seleciona o ARN apropriado do Step Function baseado em:

tenant_id: Identificador do cliente (isolamento multitenant)

process_type: Tipo de processo (ex: "judicial", "administrativo")

sub_type: Subtipo do processo (ex: "peticao_inicial", "recurso")

2. Hierarquia de Configurações
Implementa um sistema de fallback inteligente:

Busca configuração específica do tenant + tipo + subtipo

Fallback para configuração do tenant + tipo + "DEFAULT"

Fallback para configuração global + tipo + subtipo

Fallback para configuração global + tipo + "DEFAULT"

3. Isolamento Multitenant
Garante que cada tenant só acesse suas próprias configurações

Implementa validação de acesso entre tenants

Suporte a tenants administradores com acesso privilegiado

4. Versionamento de Configurações
Sistema de versionamento semântico (vX.Y.Z)

Controle de versões ativas vs. históricas

Capacidade de promover versões específicas para produção

5. Cache e Performance
Cache em memória com TTL configurável

Redução de chamadas desnecessárias ao DynamoDB

Invalidação de cache seletiva por tenant/configuração

6. Resiliência e Monitoramento
Retry automático para falhas de rede

Logs detalhados para troubleshooting

Métricas embutidas para monitoramento

Fluxo de Operação
Recebe uma requisição com (tenant_id, process_type, sub_type)

Valida acesso e parâmetros

Busca configuração na hierarquia apropriada

Retorna o ARN do Step Function correspondente

Registra métricas e logs para auditoria

Benefícios do Design
✅ Escalável: Suporta múltiplos tenants sem degradação de performance

✅ Flexível: Sistema de fallback permite configurações padrão e customizadas

✅ Seguro: Isolamento entre tenants e validação de acesso

✅ Manutenível: Versionamento permite rollbacks e updates controlados

✅ Econômico: Cache reduz custos com DynamoDB e melhora performance

Este código serve como o cérebro de orquestração para sistemas SaaS complexos, garantindo que cada cliente execute seus workflows corretos enquanto mantém isolamento e personalização.

resuma a funcao do codigo seguinte: import boto3
import os
import json
import logging
from botocore.exceptions import ClientError, BotoCoreError

# Configuração de logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Clientes AWS
sf_client = boto3.client("stepfunctions")
lambda_client = boto3.client("lambda")
dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table(os.environ["ROUTING_TABLE"])

def lambda_handler(event, context):
    """
    Agente ReAct do IABS
    - Recebe CaseID, TenantID, ProcessType, SubType e metadata
    - Consulta tabela de roteamento para localizar o workflow associado
    - Caso o workflow seja dinâmico, aciona EscolherASLNegocio
    - Invoca a Step Function correspondente
    """

    logger.info(f"[IABS_REACT_AGENT] Evento recebido: {json.dumps(event)}")

    try:
        # Extrai parâmetros obrigatórios
        process_type = event.get("process_type")
        sub_type = event.get("sub_type")
        tenant_id = event.get("tenant_id")
        case_id = event.get("case_id")

        if not process_type or not sub_type or not tenant_id or not case_id:
            logger.error("Parâmetros obrigatórios ausentes no evento")
            return {
                "statusCode": 400,
                "body": json.dumps({"error": "Parâmetros obrigatórios ausentes"})
            }

        # Consulta regra de roteamento no DynamoDB
        resp = table.get_item(Key={"process_type": process_type, "sub_type": sub_type})
        if "Item" not in resp:
            logger.warning(f"Nenhuma rota configurada para {process_type}/{sub_type}")
            return {
                "statusCode": 404,
                "body": json.dumps({"error": f"Rota não configurada para {process_type}/{sub_type}"})
            }

        workflow_arn = resp["Item"].get("workflow_stepfunction")
        dynamic_flag = resp["Item"].get("dynamic_asl", False)

        # Se precisar de ASL dinâmico, chama EscolherASLNegocio
        if dynamic_flag:
            logger.info(f"Chamando EscolherASLNegocio para {process_type}/{sub_type}")
            try:
                response = lambda_client.invoke(
                    FunctionName=os.environ["ESCOLHER_ASL_LAMBDA"],
                    InvocationType="RequestResponse",
                    Payload=json.dumps({
                        "process_type": process_type,
                        "sub_type": sub_type,
                        "tenant_id": tenant_id,
                        "case_id": case_id,
                        "metadata": event.get("metadata", {})
                    })
                )
                payload = json.loads(response["Payload"].read())
                workflow_arn = payload.get("workflow_stepfunction")

                if not workflow_arn:
                    raise ValueError("EscolherASLNegocio não retornou workflow válido")

            except Exception as e:
                logger.error(f"Erro ao invocar EscolherASLNegocio: {str(e)}")
                return {
                    "statusCode": 500,
                    "body": json.dumps({"error": "Falha na escolha dinâmica de workflow"})
                }

        # Invoca o Step Function
        logger.info(f"Invocando Step Function {workflow_arn} para case_id={case_id}")
        sf_client.start_execution(
            stateMachineArn=workflow_arn,
            input=json.dumps(event)
        )

        return {
            "statusCode": 200,
            "body": json.dumps({
                "message": "Workflow iniciado com sucesso",
                "workflow": workflow_arn,
                "case_id": case_id
            })
        }

    except (ClientError, BotoCoreError) as aws_err:
        logger.error(f"Erro AWS: {str(aws_err)}")
        return {
            "statusCode": 500,
            "body": json.dumps({"error": "Falha em comunicação com AWS"})
        }

    except Exception as e:
        logger.error(f"Erro inesperado: {str(e)}")
        return {
            "statusCode": 500,
            "body": json.dumps({"error": "Erro inesperado no agente"})
        }
Resumo da Função do Código - Agente ReAct do IABS
Função Principal
Este código implementa um Agente ReAct (Reasoning + Acting) que atua como um roteador inteligente para orquestrar workflows em um sistema multitenant. Ele decide qual workflow executar com base no contexto do caso e invoca a AWS Step Function apropriada.

Funcionalidades Principais
1. Roteamento Inteligente de Workflows
Recebe requisições com: case_id, tenant_id, process_type, sub_type e metadados

Consulta uma tabela DynamoDB para encontrar o workflow Step Function associado à combinação process_type/sub_type

2. Suporte a Workflows Dinâmicos
Verifica se o workflow requer lógica de negócio dinâmica (dynamic_asl flag)

Se necessário, chama uma função Lambda especializada (EscolherASLNegocio) para determinar o workflow mais apropriado

3. Orquestração de Execução
Invoca a Step Function correta com todos os parâmetros do caso

Gerencia toda a comunicação com serviços AWS (Lambda, Step Functions, DynamoDB)

4. Tratamento de Erros Robusto
Validação de parâmetros obrigatórios

Tratamento específico para erros AWS (ClientError, BotoCoreError)

Tratamento genérico para exceções inesperadas

Logs detalhados para debugging

Fluxo de Operação
Recebe uma requisição com os parâmetros do caso

Valida se todos os parâmetros obrigatórios estão presentes

Consulta a tabela de roteamento no DynamoDB

Decide se precisa de lógica dinâmica (chama Lambda se necessário)

Invoca a Step Function apropriada

Retorna resposta com status da operação

Benefícios do Design
✅ Desacoplamento: Separa a lógica de roteamento da execução dos workflows

✅ Flexibilidade: Suporta both workflows estáticos e dinâmicos

✅ Escalabilidade: Utiliza serviços serverless da AWS

✅ Manutenibilidade: Código limpo com tratamento de erros adequado

✅ Auditoria: Logs detalhados para rastreamento de execuções

Este agente funciona como o cérebro de orquestração do sistema, tomando decisões sobre qual workflow executar com base no contexto específico de cada caso e tenant.

