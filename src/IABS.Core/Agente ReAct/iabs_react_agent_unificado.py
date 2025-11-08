#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
IABS_REACT_AGENT_UNIFICADO - Agente de orquestração inteligente
Combina análise AI com roteamento dinâmico de workflows multitenant
"""

import boto3
import json
import logging
import os
from botocore.exceptions import ClientError

# =========================
# Configuração inicial
# =========================
# Configurar logger para monitoramento e troubleshooting
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Nome da tabela DynamoDB com configurações de roteamento
TABLE_NAME = os.getenv("WORKFLOW_CONFIGS_TABLE", "WorkflowConfigs")

# Clientes AWS para serviços utilizados
dynamodb = boto3.resource("dynamodb")  # Para consulta de configurações
sf_client = boto3.client("stepfunctions")  # Para executar Step Functions
lambda_client = boto3.client("lambda")  # Para invocar análise AI

# =========================
# Função principal unificada
# =========================
def lambda_handler(event, context):
    """
    Handler principal que integra análise AI com roteamento de workflows
    """
    try:
        # ---------------------------
        # 1. EXTRAÇÃO E VALIDAÇÃO DE PARÂMETROS
        # ---------------------------
        # Obter CaseID com fallback para diferentes formatos de input
        case_id = event.get("CaseID") or event.get("case_id")
        
        # Obter TenantID com validação de multitenancy
        tenant_id = event.get("TenantID") or event.get("tenant_id")
        
        # ProcessType define a categoria principal do processo
        process_type = event.get("ProcessType") or event.get("process_type")
        
        # Metadata contém informações adicionais para análise
        metadata = event.get("metadata", {})
        
        # Regras de processo para roteamento avançado
        rules = event.get("PROCESS_TYPE_RULES", {})

        # Validação rigorosa dos parâmetros obrigatórios
        if not all([case_id, tenant_id, process_type]):
            logger.error(f"Parâmetros obrigatórios ausentes: case_id={case_id}, tenant_id={tenant_id}, process_type={process_type}")
            return {
                "statusCode": 400,
                "body": json.dumps({
                    "error": "Parâmetros obrigatórios ausentes",
                    "required": ["CaseID", "TenantID", "ProcessType"],
                    "received": {
                        "case_id": case_id,
                        "tenant_id": tenant_id, 
                        "process_type": process_type
                    }
                })
            }

        logger.info(f"Iniciando processamento para caso {case_id} (tenant: {tenant_id}, tipo: {process_type})")

        # ---------------------------
        # 2. ANÁLISE INTELIGENTE DO CONTEÚDO (Código 1 integrado)
        # ---------------------------
        # Invocar o agente de análise AI para obter insights sobre o conteúdo
        ai_analysis_payload = {
            "CaseID": case_id,
            "TenantID": tenant_id, 
            "ProcessType": process_type,
            "metadata": metadata,
            "text": metadata.get("document_text", ""),  # Texto extraído do documento
            "documento_base64": metadata.get("documento_base64", "")  # Documento codificado
        }

        logger.info(f"Invocando análise AI para caso {case_id}")
        
        # Chamada síncrona ao agente de análise AI
        ai_response = lambda_client.invoke(
            FunctionName=os.getenv("AI_ANALYSIS_AGENT", "iabs_ai_analysis_agent_v5"),
            InvocationType="RequestResponse",
            Payload=json.dumps(ai_analysis_payload)
        )

        # Processar resposta da análise AI
        ai_result = json.loads(ai_response["Payload"].read())
        
        # Verificar se a análise AI foi bem-sucedida
        if ai_result.get("statusCode", 200) != 200:
            logger.warning(f"Análise AI retornou erro: {ai_result.get('body', 'Erro desconhecido')}")
            # Continuar mesmo com erro na análise AI (fallback para roteamento básico)
            ai_insights = {}
        else:
            # Extrair insights relevantes da análise AI
            ai_body = json.loads(ai_result["body"]) if isinstance(ai_result["body"], str) else ai_result["body"]
            ai_insights = ai_body.get("analysis", {})
            logger.info(f"Análise AI concluída: {len(ai_insights)} insights obtidos")

        # ---------------------------
        # 3. ROTEAMENTO INTELIGENTE BASEADO EM ANÁLISE AI + REGRAS
        # ---------------------------
        # Determinar o subtipo do processo baseado na análise AI ou regras padrão
        sub_type = determinar_subtipo_inteligente(process_type, ai_insights, rules, metadata)
        
        logger.info(f"Subtipo determinado: {sub_type} para processo {process_type}")

        # Consultar tabela de roteamento para encontrar workflow apropriado
        routing_table = dynamodb.Table(TABLE_NAME)
        
        try:
            # Buscar configuração específica para a combinação process_type + sub_type
            resp = routing_table.get_item(
                Key={
                    "process_type": process_type, 
                    "sub_type": sub_type
                }
            )
            
            # Verificar se encontrou configuração
            if "Item" not in resp:
                logger.warning(f"Nenhuma rota específica encontrada para {process_type}/{sub_type}")
                
                # Fallback: buscar configuração padrão para o process_type
                resp = routing_table.get_item(
                    Key={
                        "process_type": process_type,
                        "sub_type": "DEFAULT"  # Configuração padrão
                    }
                )
                
                if "Item" not in resp:
                    return {
                        "statusCode": 404,
                        "body": json.dumps({
                            "error": f"Nenhum workflow configurado para {process_type} (nem específico nem padrão)",
                            "case_id": case_id,
                            "tenant_id": tenant_id
                        })
                    }
                
                logger.info(f"Usando workflow padrão para {process_type}")

            # Extrair ARN do Step Function
            workflow_arn = resp["Item"]["workflow_stepfunction"]
            workflow_version = resp["Item"].get("version", "v1.0.0")
            workflow_description = resp["Item"].get("description", "")
            
            logger.info(f"Workflow selecionado: {workflow_arn} (versão {workflow_version})")

        except ClientError as e:
            logger.error(f"Erro ao consultar tabela de roteamento: {str(e)}")
            return {
                "statusCode": 500,
                "body": json.dumps({
                    "error": "Falha na consulta de configurações",
                    "details": str(e)
                })
            }

        # ---------------------------
        # 4. EXECUÇÃO DO WORKFLOW COM CONTEXTO ENRIQUECIDO
        # ---------------------------
        # Preparar input enriquecido com análise AI para o Step Function
        execution_input = {
            "CaseID": case_id,
            "TenantID": tenant_id,
            "ProcessType": process_type,
            "SubType": sub_type,  # Novo: subtipo determinado inteligentemente
            "metadata": metadata,
            "workflow_version": workflow_version,
            "ai_analysis": ai_insights,  # Novo: insights da análise AI
            "routing_strategy": "ai_enhanced",  # Novo: indicador de roteamento inteligente
            "timestamp": context.aws_request_id  # Para rastreabilidade
        }

        # Executar Step Function com input enriquecido
        try:
            sf_response = sf_client.start_execution(
                stateMachineArn=workflow_arn,
                name=f"exec-{case_id}-{context.aws_request_id[-8:]}",  # Nome único para rastreamento
                input=json.dumps(execution_input)
            )
            
            execution_arn = sf_response["executionArn"]
            logger.info(f"Step Function iniciada: {execution_arn}")

        except ClientError as e:
            logger.error(f"Erro ao iniciar Step Function: {str(e)}")
            return {
                "statusCode": 500,
                "body": json.dumps({
                    "error": "Falha ao executar workflow",
                    "details": str(e)
                })
            }

        # ---------------------------
        # 5. RESPOSTA AO CHAMADOR
        # ---------------------------
        response_payload = {
            "message": "Workflow iniciado com sucesso",
            "workflow_arn": workflow_arn,
            "execution_arn": execution_arn,
            "version": workflow_version,
            "case_id": case_id,
            "tenant_id": tenant_id,
            "process_type": process_type,
            "sub_type": sub_type,
            "ai_analysis_included": bool(ai_insights),  # Indicador se análise AI foi usada
            "routing_strategy": "ai_enhanced" if ai_insights else "fallback_basic"
        }

        return {
            "statusCode": 200,
            "headers": {
                "Content-Type": "application/json",
                "X-Case-ID": case_id,
                "X-Tenant-ID": tenant_id
            },
            "body": json.dumps(response_payload, ensure_ascii=False)
        }

    except Exception as e:
        # Tratamento de erro genérico para exceções não previstas
        logger.error(f"Erro interno não tratado: {str(e)}", exc_info=True)
        return {
            "statusCode": 500,
            "body": json.dumps({
                "error": "Erro interno no processamento",
                "case_id": case_id if 'case_id' in locals() else "unknown",
                "request_id": context.aws_request_id if context else "unknown"
            })
        }

# =========================
# Funções auxiliares
# =========================
def determinar_subtipo_inteligente(process_type, ai_insights, rules, metadata):
    """
    Determina o subtipo do processo usando análise AI e regras de negócio
    """
    # Prioridade 1: Análise AI se disponível e confiável
    if ai_insights and ai_insights.get("confidence", 0) > 0.7:
        ai_subtype = ai_insights.get("document_type") or ai_insights.get("recommended_subtype")
        if ai_subtype:
            logger.info(f"Subtipo determinado por AI: {ai_subtype}")
            return ai_subtype
    
    # Prioridade 2: Regras de negócio explícitas
    if rules and process_type in rules:
        rule_subtype = rules[process_type].get("default_subtype")
        if rule_subtype:
            logger.info(f"Subtipo determinado por regra: {rule_subtype}")
            return rule_subtype
    
    # Prioridade 3: Metadados do documento
    metadata_subtype = metadata.get("document_subtype") or metadata.get("tipo_documento")
    if metadata_subtype:
        logger.info(f"Subtipo determinado por metadados: {metadata_subtype}")
        return metadata_subtype
    
    # Fallback: subtipo genérico baseado no process_type
    default_subtypes = {
        "judicial": "processo_generico",
        "administrativo": "requerimento",
        "fiscal": "declaracao"
    }
    
    fallback_subtype = default_subtypes.get(process_type, "padrao")
    logger.info(f"Subtipo fallback: {fallback_subtype}")
    return fallback_subtype

# =========================
# Função de saúde do serviço
# =========================
def health_check():
    """Endpoint de saúde para monitoramento"""
    return {
        "statusCode": 200,
        "body": json.dumps({
            "status": "healthy",
            "service": "iabs_react_agent_unificado",
            "timestamp": __import__("datetime").datetime.utcnow().isoformat()
        })
    }

# =========================
# Handler alternativo para testes
# =========================
if __name__ == "__main__":
    # Teste local da função
    test_event = {
        "CaseID": "TEST-001",
        "TenantID": "TJ-SP",
        "ProcessType": "judicial",
        "metadata": {
            "document_text": "Petição inicial sobre contrato comercial...",
            "document_type": "peticao_inicial"
        }
    }
    
    class MockContext:
        aws_request_id = "test-request-123"
    
    result = lambda_handler(test_event, MockContext())
    print("Resultado do teste:", json.dumps(result, indent=2, ensure_ascii=False))