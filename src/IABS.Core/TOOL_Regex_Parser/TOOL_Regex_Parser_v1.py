#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_Regex_Parser_v1.py
IABS Multitenant SaaS - Extração estruturada via Regex
Versão aprimorada com logs, configuração dinâmica e saída DynamoDB opcional.
"""

import boto3
import json
import re
import os
import logging
from datetime import datetime
from botocore.exceptions import ClientError

# =========================
# Configuração inicial
# =========================
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Clients AWS
dynamodb = boto3.client("dynamodb")
s3 = boto3.client("s3")

# =========================
# Funções utilitárias
# =========================
def load_regex_config(tenant_id: str, contexto: str) -> dict:
    """
    Carrega os padrões regex a partir de S3 (se configurado)
    ou usa o padrão local embutido.
    """
    bucket = os.getenv("REGEX_CONFIG_BUCKET")
    key = f"regex_patterns/{tenant_id}/{contexto}.json"

    if bucket:
        try:
            response = s3.get_object(Bucket=bucket, Key=key)
            return json.loads(response["Body"].read())
        except ClientError as e:
            logger.warning(f"[WARN] Não foi possível carregar {key} do S3: {str(e)}")
    
    # Padrões default embutidos
    return {
        "judicial": {
            "NumeroProcesso": [r"\b\d{7}-\d{2}\.\d{4}\.\d\.\d{2}\.\d{4}\b"],
            "ValorCausa": [r"R\$\s?[\d\.,]+"],
            "NomeJuiz": [r"Ju[ií]z(?:a)?\s*[:\-]?\s*([A-Z][A-Za-z\s]+)"]
        },
        "administrativo": {
            "ProcessoAdministrativo": [r"PA\s?\d{4,10}/\d{4}"],
            "CNPJ": [r"\d{2}\.\d{3}\.\d{3}/\d{4}-\d{2}"],
            "ResponsavelTecnico": [r"Respons[áa]vel\s*T[ée]cnico\s*[:\-]?\s*([A-Z][A-Za-z\s]+)"]
        },
        "tributario": {
            "AutoInfracao": [r"AI\s?\d{5,8}/\d{4}"],
            "CPF": [r"\b\d{3}\.\d{3}\.\d{3}-\d{2}\b"],
            "ValorCredito": [r"R\$\s?[\d\.,]+"]
        }
    }.get(contexto.lower(), {})

# =========================
# Função principal
# =========================
def lambda_handler(event, context=None):
    """
    Executa a extração de campos com base no contexto e tenant.
    """
    tenant_id = event.get("TenantID", "default_tenant")
    contexto = event.get("Contexto", "judicial").lower()
    text_input = event.get("Texto", "")
    persist = event.get("Persist", False)

    logger.info(f"[INFO] Executando Regex Parser - Tenant: {tenant_id}, Contexto: {contexto}")

    regex_patterns = load_regex_config(tenant_id, contexto)
    extracted = []

    for field, patterns in regex_patterns.items():
        value = None
        for pattern in patterns:
            match = re.search(pattern, text_input)
            if match:
                value = match.group(0)
                break  # para no primeiro padrão que encontrar
        extracted.append({
            "Campo": field,
            "Valor": value,
            "Timestamp": datetime.utcnow().isoformat()
        })

    # Exibe resultados na tela
    print("\n=== RESULTADOS EXTRAÍDOS ===")
    for item in extracted:
        print(f"{item['Campo']}: {item['Valor']}")

    # Persiste no DynamoDB se configurado
    if persist:
        try:
            for item in extracted:
                dynamodb.put_item(
                    TableName=os.getenv("DYNAMODB_TABLE", "IABS_Regex_Results"),
                    Item={
                        "TenantID": {"S": tenant_id},
                        "Campo": {"S": item["Campo"]},
                        "Valor": {"S": item["Valor"] or "N/A"},
                        "Contexto": {"S": contexto},
                        "Timestamp": {"S": item["Timestamp"]}
                    }
                )
            logger.info("[OK] Resultados gravados no DynamoDB.")
        except ClientError as e:
            logger.error(f"[ERRO] Falha ao gravar no DynamoDB: {str(e)}")

    return {"TenantID": tenant_id, "Contexto": contexto, "Resultados": extracted}

# =========================
# Execução local para teste
# =========================
if __name__ == "__main__":
    exemplo_event = {
        "TenantID": "TJ-SP",
        "Contexto": "judicial",
        "Texto": """
        Processo nº 0001234-56.2024.8.26.0000
        Vara Cível Central
        Juiz: Carlos Alberto de Souza
        Valor da causa: R$ 12.345,67
        """,
        "Persist": False
    }

    result = lambda_handler(exemplo_event)
    print(json.dumps(result, indent=4, ensure_ascii=False))
