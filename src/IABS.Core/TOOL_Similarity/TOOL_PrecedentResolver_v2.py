#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_PrecedentResolver_v1.py
Módulo de Resolução de Precedentes - IABS Multitenant SaaS

Funcionalidades:
1. Recebe caso atual e busca precedentes relevantes no corpus histórico.
2. Integra TOOL_Similarity_v2 para cálculo de similaridade.
3. Utiliza BERTimbau para gerar justificativa explicativa (resumo legal do precedente).
4. Retorna lista de precedentes aplicáveis com score de similaridade, resolução e link.
5. Compatível com Step Functions 2STE (multi-tenant).

Melhorias futuras: aprendizado contínuo, trigger de revisão automática, integração com Bedrock para embeddings dinâmicos.
"""

import boto3
import json
import os
import logging
from typing import List, Dict, Any
from datetime import datetime
from decimal import Decimal

# ==============================
# CONFIGURAÇÃO DE LOGS
# ==============================
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# ==============================
# CLIENTES AWS
# ==============================
dynamodb = boto3.resource("dynamodb")  # DynamoDB para armazenar resoluções
sagemaker = boto3.client("sagemaker-runtime")  # SageMaker para BERTimbau
lambda_client = boto3.client("lambda")  # Para chamar TOOL_Similarity_v2

# ==============================
# VARIÁVEIS DE AMBIENTE
# ==============================
CORPUS_TABLE = os.getenv("CORPUS_TABLE", "IABS_Corpus_v3")
CASE_LINK_BASE = os.getenv("CASE_LINK_BASE", "https://iabs.app/cases/")
SIMILARITY_LAMBDA = os.getenv("SIMILARITY_LAMBDA", "TOOL_Similarity_v2")
BERTIMBAU_ENDPOINT = os.getenv("BERTIMBAU_ENDPOINT", "iabs-bertimbau-endpoint")

# ==============================
# FUNÇÃO AUXILIAR: gerar justificativa com BERTimbau
# ==============================
def generate_precedent_justification(text: str, precedent_case: str) -> str:
    """
    Envia o texto do caso atual + caso precedente para BERTimbau,
    retornando uma justificativa explicativa resumida.
    """
    try:
        payload = {
            "text": text,
            "precedent_case": precedent_case
        }
        response = sagemaker.invoke_endpoint(
            EndpointName=BERTIMBAU_ENDPOINT,
            ContentType="application/json",
            Body=json.dumps(payload)
        )
        result = json.loads(response['Body'].read())
        return result.get("justification", "Justificativa não disponível")
    except Exception as e:
        logger.warning(f"Erro na geração de justificativa BERTimbau: {e}")
        return "Justificativa não disponível"

# ==============================
# FUNÇÃO PRINCIPAL: resolver precedentes
# ==============================
def lambda_handler(event, context):
    """
    Handler principal para Step Functions 2STE.
    Parâmetros esperados:
    {
      "TenantID": "TJ-SP",
      "CaseID": "1234",
      "ProcessType": "Judicial",
      "Text": "conteúdo do processo",
      "SimilarityThreshold": 0.85
    }
    """
    try:
        tenant_id = event.get("TenantID")
        case_id = event.get("CaseID")
        process_type = event.get("ProcessType")
        text = event.get("Text", "")
        threshold = float(event.get("SimilarityThreshold", 0.85))

        logger.info(f"Resolvendo precedentes para IDCase={case_id}, Tenant={tenant_id}, Tipo={process_type}")

        # 1️⃣ Chamar TOOL_Similarity_v2 via Lambda para obter casos similares
        similarity_payload = {
            "TenantID": tenant_id,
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

        similarity_result = json.loads(response['Payload'].read())
        similar_cases = similarity_result.get("SimilarCases", [])

        # 2️⃣ Gerar justificativas para cada precedente encontrado
        for case in similar_cases:
            case_id_precedent = case["IDCase"]
            case["Justification"] = generate_precedent_justification(text, case_id_precedent)

        # 3️⃣ Montar resultado final
        result = {
            "TenantID": tenant_id,
            "CaseID": case_id,
            "ProcessType": process_type,
            "SimilarityThreshold": threshold,
            "PrecedentsCount": len(similar_cases),
            "Precedents": similar_cases,
            "Timestamp": datetime.utcnow().isoformat()
        }

        # 4️⃣ Persistência no DynamoDB
        try:
            table = dynamodb.Table(CORPUS_TABLE)
            table.put_item(Item=json.loads(json.dumps(result), parse_float=Decimal))
        except Exception as e:
            logger.warning(f"Falha ao gravar resoluções no DynamoDB: {e}")

        return result

    except Exception as e:
        logger.error(f"Erro geral no TOOL_PrecedentResolver_v1: {e}")
        return {"status": "Error", "message": str(e)}

# ==============================
# MELHORIAS FUTURAS
# ==============================
"""
1. Aprimorar integração com Bedrock para embeddings dinâmicos diretamente neste módulo.
2. Implementar aprendizado contínuo: casos novos alimentam corpus automaticamente.
3. Adicionar alerta SNS quando precedentes de alta similaridade (>0.95) forem encontrados.
4. Métricas agregadas no DynamoDB (ex.: média de similaridade e justificativa por Tenant e Tipo de Processo).
5. Suporte a workflows multilingues para precedentes internacionais.
"""
if __name__ == "__main__":
    # Teste local simples
    test_event = {
        "TenantID": "TJ-SP",
        "CaseID": "1234",
        "ProcessType": "Judicial",
        "Text": "Exemplo de conteúdo do processo judicial para teste.",
        "SimilarityThreshold": 0.85
    }
    print(lambda_handler(test_event, None)) 