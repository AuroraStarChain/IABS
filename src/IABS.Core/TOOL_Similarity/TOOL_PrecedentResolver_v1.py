#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_PrecedentResolver_v2.py
Versão aprimorada - compatível com Step Function INTEGRATION_EXTERNA (2STE)
"""

import boto3, json, os, logging
from datetime import datetime
from decimal import Decimal
from typing import Dict, Any, List

# ============= CONFIGURAÇÕES =============
logger = logging.getLogger()
logger.setLevel(logging.INFO)
dynamodb = boto3.resource("dynamodb")
sagemaker = boto3.client("sagemaker-runtime")
lambda_client = boto3.client("lambda")
bedrock = boto3.client("bedrock-runtime")
sns = boto3.client("sns")
s3 = boto3.client("s3")

# VARIÁVEIS DE AMBIENTE
CORPUS_TABLE = os.getenv("CORPUS_TABLE", "IABS_Corpus_v3")
SIMILARITY_LAMBDA = os.getenv("SIMILARITY_LAMBDA", "TOOL_Similarity_v2")
BERTIMBAU_ENDPOINT = os.getenv("BERTIMBAU_ENDPOINT", "iabs-bertimbau-endpoint")
SNS_ALERT_TOPIC = os.getenv("SNS_ALERT_TOPIC", "")
CASE_LINK_BASE = os.getenv("CASE_LINK_BASE", "https://iabs.app/cases/")

# ============= FUNÇÕES AUXILIARES =============

def validate_2STE_event(event: Dict[str, Any]) -> str:
    """Verifica campos obrigatórios do evento 2STE"""
    required = ["TenantID", "CaseID", "ProcessType"]
    for r in required:
        if not event.get(r):
            return f"Campo obrigatório ausente: {r}"
    return ""

def fetch_text_from_s3(bucket: str, key: str) -> str:
    """Baixa documento do S3 se texto não vier no evento"""
    try:
        resp = s3.get_object(Bucket=bucket, Key=key)
        return resp["Body"].read().decode("utf-8", errors="ignore")
    except Exception as e:
        logger.warning(f"Falha ao obter texto do S3 {bucket}/{key}: {e}")
        return ""

def generate_justification_bedrock(current_text: str, precedent_text: str) -> str:
    """Gera justificativa via Bedrock (Claude ou Titan)"""
    try:
        payload = {
            "input_text": f"Explique em 3 linhas o motivo jurídico de semelhança entre os dois casos:\n{current_text}\n---\n{precedent_text}"
        }
        resp = bedrock.invoke_model(
            modelId=os.getenv("BEDROCK_MODEL_ID", "anthropic.claude-3-sonnet"),
            contentType="application/json",
            body=json.dumps(payload)
        )
        return json.loads(resp["body"]).get("output_text", "Justificativa não disponível")
    except Exception as e:
        logger.warning(f"Falha Bedrock: {e}")
        return "Justificativa não disponível"

def publish_high_similarity_alert(tenant_id: str, case_id: str, precedents: List[Dict[str, Any]]):
    """Dispara alerta SNS se encontrar precedentes com similaridade > 0.95"""
    if not SNS_ALERT_TOPIC:
        return
    high = [p for p in precedents if p["SimilarityScore"] >= 0.95]
    if high:
        msg = f"[ALERTA] Casos similares >0.95 encontrados para {case_id} ({tenant_id})\n{json.dumps(high, indent=2)}"
        sns.publish(TopicArn=SNS_ALERT_TOPIC, Message=msg, Subject="Alerta de Alta Similaridade IABS")

def aggregate_precedent_metrics(precedents: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Calcula métricas médias e identifica o precedente mais relevante"""
    if not precedents:
        return {"avg_score": 0, "top_case": None}
    avg = sum(p["SimilarityScore"] for p in precedents) / len(precedents)
    top = max(precedents, key=lambda x: x["SimilarityScore"])
    return {"avg_score": round(avg, 3), "top_case": top}

# ============= HANDLER PRINCIPAL =============
def lambda_handler(event, context):
    """Fluxo principal compatível com Step Function 2STE"""
    try:
        err = validate_2STE_event(event)
        if err:
            return {"status": "Error", "message": err}

        tenant = event["TenantID"]
        case_id = event["CaseID"]
        process_type = event["ProcessType"]
        threshold = float(event.get("SimilarityThreshold", 0.85))
        correlation = event.get("CorrelationID", "")
        text = event.get("Text", "")
        s3_key = event.get("S3Key")
        s3_bucket = event.get("S3Bucket")
        user_id = event.get("UserID", "system")

        # Fallback: baixar texto do S3
        if not text and s3_bucket and s3_key:
            text = fetch_text_from_s3(s3_bucket, s3_key)

        # Chamar TOOL_Similarity_v2
        similarity_payload = {
            "TenantID": tenant,
            "CaseID": case_id,
            "ProcessType": process_type,
            "Text": text,
            "SimilarityThreshold": threshold
        }
        response = lambda_client.invoke(
            FunctionName=SIMILARITY_LAMBDA,
            InvocationType="RequestResponse",
            Payload=json.dumps(similarity_payload)
        )
        similarity_result = json.loads(response["Payload"].read())
        precedents = similarity_result.get("SimilarCases", [])

        # Justificativas híbridas
        for p in precedents:
            pid = p["IDCase"]
            try:
                p["Justification"] = generate_justification_bedrock(text, pid)
            except Exception:
                p["Justification"] = "Erro na justificativa"

        metrics = aggregate_precedent_metrics(precedents)
        publish_high_similarity_alert(tenant, case_id, precedents)

        result = {
            "TenantID": tenant,
            "CaseID": case_id,
            "ProcessType": process_type,
            "UserID": user_id,
            "CorrelationID": correlation,
            "SimilarityThreshold": threshold,
            "PrecedentsCount": len(precedents),
            "Precedents": precedents,
            "Metrics": metrics,
            "Timestamp": datetime.utcnow().isoformat()
        }

        # Persistir no DynamoDB
        table = dynamodb.Table(CORPUS_TABLE)
        table.put_item(Item=json.loads(json.dumps(result), parse_float=Decimal))

        return {"status": "ok", "data": result}

    except Exception as e:
        logger.error(f"Erro geral no TOOL_PrecedentResolver_v2: {e}")
        return {"status": "Error", "message": str(e)}
# ==============================    