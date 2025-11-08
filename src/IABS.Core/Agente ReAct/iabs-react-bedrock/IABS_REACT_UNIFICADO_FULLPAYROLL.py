#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
IABS_REACT_AGENT_UNIFICADO - Agente de orquestração inteligente
Combina análise AI com roteamento dinâmico de workflows multitenant.
Agora com payload enriquecido para Step Functions (TOOL).
"""

import boto3
import json
import logging
import os
import uuid
from datetime import datetime
from botocore.exceptions import ClientError

# =========================
# Configuração inicial
# =========================
logger = logging.getLogger()
logger.setLevel(logging.INFO)

TABLE_NAME = os.getenv("WORKFLOW_CONFIGS_TABLE", "WorkflowConfigs")

dynamodb = boto3.resource("dynamodb")
sf_client = boto3.client("stepfunctions")
lambda_client = boto3.client("lambda")

# =========================
# Função principal
# =========================
def lambda_handler(event, context):
    try:
        # ---------------------------
        # 1. EXTRAÇÃO DE PARÂMETROS
        # ---------------------------
        case_id = event.get("CaseID") or event.get("case_id")
        tenant_id = event.get("TenantID") or event.get("tenant_id")
        process_type = event.get("ProcessType") or event.get("process_type")
        metadata = event.get("metadata", {})
        rules = event.get("PROCESS_TYPE_RULES", {})

        if not all([case_id, tenant_id, process_type]):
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

        logger.info(f"[{tenant_id}] Iniciando processamento do caso {case_id} ({process_type})")

        # ---------------------------
        # 2. ANÁLISE AI
        # ---------------------------
        ai_payload = {
            "CaseID": case_id,
            "TenantID": tenant_id,
            "ProcessType": process_type,
            "metadata": metadata,
            "text": metadata.get("document_text", ""),
            "documento_base64": metadata.get("documento_base64", "")
        }

        ai_response = lambda_client.invoke(
            FunctionName=os.getenv("AI_ANALYSIS_AGENT", "iabs_ai_analysis_agent_v6"),
            InvocationType="RequestResponse",
            Payload=json.dumps(ai_payload)
        )

        ai_result = json.loads(ai_response["Payload"].read())
        ai_insights = {}

        if ai_result.get("statusCode", 200) == 200:
            ai_body = json.loads(ai_result["body"]) if isinstance(ai_result["body"], str) else ai_result["body"]
            ai_insights = ai_body.get("analysis", {})
            logger.info(f"[{tenant_id}] Análise AI concluída com {len(ai_insights)} insights")
        else:
            logger.warning(f"[{tenant_id}] Erro na análise AI: {ai_result}")

        # ---------------------------
        # 3. ROTEAMENTO
        # ---------------------------
        sub_type = determinar_subtipo_inteligente(process_type, ai_insights, rules, metadata)
        routing_table = dynamodb.Table(TABLE_NAME)

        try:
            resp = routing_table.get_item(Key={"process_type": process_type, "sub_type": sub_type})
            if "Item" not in resp:
                resp = routing_table.get_item(Key={"process_type": process_type, "sub_type": "DEFAULT"})
                if "Item" not in resp:
                    return {
                        "statusCode": 404,
                        "body": json.dumps({"error": f"Nenhum workflow configurado para {process_type}"})
                    }
            workflow_arn = resp["Item"]["workflow_stepfunction"]
            workflow_version = resp["Item"].get("version", "v1.0.0")
        except ClientError as e:
            return {
                "statusCode": 500,
                "body": json.dumps({"error": "Falha na consulta de roteamento", "details": str(e)})
            }

        # ---------------------------
        # 4. EXECUÇÃO DO WORKFLOW (payload enriquecido)
        # ---------------------------
        correlation_id = str(uuid.uuid4())
        enriched_payload = {
            "CaseID": case_id,
            "TenantID": tenant_id,
            "ProcessType": process_type,
            "SubType": sub_type,
            "Metadata": metadata,
            "DocumentID": event.get("document_id"),
            "S3Key": event.get("s3_key"),
            "WorkflowARN": workflow_arn,
            "ConfigSource": resp["Item"].get("PK", "unknown"),
            "Version": workflow_version,
            "CorrelationID": correlation_id,
            "Timestamp": datetime.utcnow().isoformat(),
            "AgentTrace": f"Workflow {process_type}/{sub_type} roteado por {tenant_id}",
            "ai_analysis": ai_insights,
            "routing_strategy": "ai_enhanced" if ai_insights else "fallback_basic"
        }

        sf_response = sf_client.start_execution(
            stateMachineArn=workflow_arn,
            name=f"exec-{case_id}-{context.aws_request_id[-8:]}",
            input=json.dumps(enriched_payload)
        )

        return {
            "statusCode": 200,
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps({
                "message": "Workflow iniciado com sucesso",
                "workflow_arn": workflow_arn,
                "execution_arn": sf_response["executionArn"],
                "correlation_id": correlation_id,
                "case_id": case_id,
                "tenant_id": tenant_id,
                "process_type": process_type,
                "sub_type": sub_type,
                "ai_analysis_included": bool(ai_insights),
                "routing_strategy": enriched_payload["routing_strategy"]
            }, ensure_ascii=False)
        }

    except Exception as e:
        logger.error(f"Erro inesperado: {str(e)}", exc_info=True)
        return {
            "statusCode": 500,
            "body": json.dumps({"error": "Erro interno no processamento", "details": str(e)})
        }

# =========================
# Funções auxiliares
# =========================
def determinar_subtipo_inteligente(process_type, ai_insights, rules, metadata):
    if ai_insights and ai_insights.get("confidence", 0) > 0.7:
        return ai_insights.get("document_type") or ai_insights.get("recommended_subtype")
    if rules and process_type in rules:
        return rules[process_type].get("default_subtype")
    return metadata.get("document_subtype") or {"judicial": "processo_generico", "administrativo": "requerimento"}.get(process_type, "padrao")

# =========================
# Health check
# =========================
def health_check():
    return {
        "statusCode": 200,
        "body": json.dumps({"status": "healthy", "service": "iabs_react_agent_unificado"})
    }

# =========================
# Teste local
# =========================
if __name__ == "__main__":
    test_event = {
        "CaseID": "TEST-001",
        "TenantID": "TJ-SP",
        "ProcessType": "judicial",
        "metadata": {"document_text": "Petição inicial sobre contrato comercial..."}
    }
    class MockContext: aws_request_id = "test-12345678"
    print(lambda_handler(test_event, MockContext()))
