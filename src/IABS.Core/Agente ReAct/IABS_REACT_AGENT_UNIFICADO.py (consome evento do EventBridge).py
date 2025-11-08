#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
IABS_REACT_AGENT_UNIFICADO
Consome eventos do EventBridge e decide workflow.
"""

import boto3
import json
import logging
import os

logger = logging.getLogger()
logger.setLevel(logging.INFO)

sf_client = boto3.client("stepfunctions")

def lambda_handler(event, context):
    """
    Recebe eventos do EventBridge (DocumentAnalyzed)
    e roteia para o workflow correto em Step Functions.
    """
    try:
        for record in event.get("Records", []):
            detail = json.loads(record["body"]) if "body" in record else record.get("detail")

            tenant_id = detail["TenantID"]
            case_id = detail["CaseID"]
            ai_summary = detail["AISummary"]

            logger.info(f"[REACT_AGENT] Evento recebido: Tenant={tenant_id}, Case={case_id}")

            # Regras simples de roteamento (exemplo)
            if "tributário" in ai_summary.lower():
                workflow_arn = os.environ["WORKFLOW_TRIBUTARIO_ARN"]
            elif "judicial" in ai_summary.lower():
                workflow_arn = os.environ["WORKFLOW_JUDICIAL_ARN"]
            else:
                workflow_arn = os.environ["WORKFLOW_ADMINISTRATIVO_ARN"]

            # Dispara Step Function
            sf_client.start_execution(
                stateMachineArn=workflow_arn,
                input=json.dumps(detail)
            )

            logger.info(f"Workflow disparado: {workflow_arn}")

        return {"status": "success"}

    except Exception as e:
        logger.error(f"Erro no REACT_AGENT: {str(e)}")
        raise
