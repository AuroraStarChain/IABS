#!/usr/bin/env python3
# -*- coding: utf-8 -*- 

"""
IABS AI Analysis Agent v6
Extensão da v5 com classificação automática de `process_type` (administrativo, judicial, tributário).
"""

import os
import json
import base64
import uuid
from datetime import datetime
import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
import logging

# =========================
# Configurações via ENV
# =========================
APP_NAME = os.getenv("APP_NAME", "iabs_ai_analysis_agent_v6")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
MODEL_ID = os.getenv("BEDROCK_MODEL_ID", "anthropic.claude-3-sonnet-20240229-v1:0")
MAX_TOKENS = int(os.getenv("BEDROCK_MAX_TOKENS", "512"))
TEMPERATURE = float(os.getenv("BEDROCK_TEMPERATURE", "0.5"))
READ_TIMEOUT = int(os.getenv("READ_TIMEOUT", "20"))
CONNECT_TIMEOUT = int(os.getenv("CONNECT_TIMEOUT", "5"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))

# Config BERTimbau
USE_BERTIMBAU = os.getenv("USE_BERTIMBAU", "true").lower() == "true"
BERTIMBAU_THRESHOLD = float(os.getenv("BERTIMBAU_THRESHOLD", "0.7"))
BERTIMBAU_ENDPOINT = os.getenv("BERTIMBAU_ENDPOINT", "https://bertimbau-api.example.com/predict")
MAX_DOC_LENGTH = int(os.getenv("MAX_DOC_LENGTH", "2000"))

# Multitenant
TENANT_HEADER = os.getenv("TENANT_HEADER", "x-tenant-id")
DEFAULT_TENANT = os.getenv("DEFAULT_TENANT", "default")
ENABLE_TENANT_ISOLATION = os.getenv("ENABLE_TENANT_ISOLATION", "true").lower() == "true"

# =========================
# Logger
# =========================
logger = logging.getLogger(APP_NAME)
logger.setLevel(os.getenv("LOG_LEVEL", "INFO"))
if not logger.handlers:
    handler = logging.StreamHandler()
    formatter = logging.Formatter('%(message)s')
    handler.setFormatter(formatter)
    logger.addHandler(handler)

def json_log(level: str, message: str, tenant_id: str = None, **kwargs):
    payload = {
        "ts": datetime.utcnow().isoformat(),
        "level": level,
        "app": APP_NAME,
        "message": message,
        "tenant_id": tenant_id or "unknown"
    }
    payload.update(kwargs or {})
    line = json.dumps(payload, ensure_ascii=False)
    getattr(logger, level.lower(), logger.info)(line)

# =========================
# Mapeamento de termos-chave → ProcessType
# =========================
PROCESS_TYPE_RULES = {
    "judicial": [
        "juiz", "sentença", "acórdão", "tribunal", "vara cível",
        "processo nº", "petição inicial", "réu", "autor"
    ],
    "tributario": [
        "receita federal", "auto de infração", "imposto", "tributo",
        "darf", "lançamento fiscal", "cobrança tributária"
    ],
    "administrativo": [
        "portaria", "resolução", "ato administrativo", "contrato administrativo",
        "licitação", "parecer", "decreto"
    ]
}

def classify_process_type(text: str) -> str:
    """Classifica o tipo de processo com base em termos-chave simples"""
    text_lower = text.lower()
    for p_type, keywords in PROCESS_TYPE_RULES.items():
        for kw in keywords:
            if kw in text_lower:
                return p_type
    return "administrativo"  # fallback padrão

# =========================
# Bedrock client cache
# =========================
_bedrock_clients = {}
def get_bedrock_client(region_name=AWS_REGION, tenant_id=None):
    cache_key = f"{region_name}_{tenant_id or 'default'}"
    if cache_key not in _bedrock_clients:
        boto_config = Config(
            retries={"max_attempts": MAX_RETRIES, "mode": "standard"},
            read_timeout=READ_TIMEOUT,
            connect_timeout=CONNECT_TIMEOUT
        )
        _bedrock_clients[cache_key] = boto3.client(
            service_name="bedrock-runtime",
            region_name=region_name,
            config=boto_config
        )
    return _bedrock_clients[cache_key]

# =========================
# BERTimbau mock
# =========================
def analyze_with_bertimbau(text: str, tenant_id: str, correlation_id: str) -> dict:
    processed_text = text[:MAX_DOC_LENGTH]
    return {
        "is_legal_document": True,
        "confidence": 0.85,
        "document_type": "petição_inicial",
        "key_entities": ["réu", "autor"],
        "legal_topics": ["direito_civil"],
        "risk_level": "medium"
    }

# =========================
# Claude call
# =========================
def call_bedrock_claude(prompt: str, correlation_id: str, tenant_id: str) -> str:
    body = {
        "anthropic_version": "bedrock-2023-05-31",
        "max_tokens": MAX_TOKENS,
        "temperature": TEMPERATURE,
        "messages": [{"role": "user", "content": [{"type": "text", "text": prompt}]}]
    }
    bedrock_client = get_bedrock_client(tenant_id=tenant_id)
    response = bedrock_client.invoke_model(
        modelId=MODEL_ID,
        body=json.dumps(body),
        contentType="application/json",
        accept="application/json"
    )
    payload = json.loads(response["body"].read())
    content = payload.get("content", [])
    return content[0].get("text", "") if content else ""

# =========================
# Lambda handler
# =========================
def lambda_handler(event, context):
    correlation_id = getattr(context, "aws_request_id", None) or str(uuid.uuid4())
    tenant_id = event.get("tenant_id", DEFAULT_TENANT)
    text = event.get("text", "")

    # Análise BERTimbau
    bertimbau_analysis = analyze_with_bertimbau(text, tenant_id, correlation_id) if USE_BERTIMBAU else None
    
    # Prompt para Claude
    prompt = f"Analise o texto a seguir e sugira classificações jurídicas:\n{text}"
    claude_analysis = call_bedrock_claude(prompt, correlation_id, tenant_id)

    # Determinação do process_type
    process_type = classify_process_type(text)
    json_log("INFO", "Classificação de processo definida",
             tenant_id=tenant_id,
             correlation_id=correlation_id,
             process_type=process_type)

    result = {
        "correlation_id": correlation_id,
        "tenant_id": tenant_id,
        "timestamp": datetime.utcnow().isoformat(),
        "process_type": process_type,
        "analysis": {
            "bertimbau_analysis": bertimbau_analysis,
            "claude_analysis": claude_analysis
        }
    }

    return {
        "statusCode": 200,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(result, ensure_ascii=False)
    }

# =========================
# Teste local
# =========================
if __name__ == "__main__":
    class _Ctx: aws_request_id = str(uuid.uuid4())
    samples = [
        {"tenant_id": "t1", "text": "EXMO. SR. DR. JUIZ DE DIREITO ... Sentença proferida"},
        {"tenant_id": "t2", "text": "Receita Federal lavrou Auto de Infração nº 12345"},
        {"tenant_id": "t3", "text": "Portaria nº 2025 publicada em Diário Oficial"}
    ]
    for ev in samples:
        print(lambda_handler(ev, _Ctx()))
        json_log("ERROR", "Erro ao processar evento", tenant_id=event.get("tenant_id"), error=str(e))
        return {
            "statusCode": 500,
            "mensagem": "Erro interno ao processar o documento."
        }       
    