#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_Similarity_v1.py
Módulo de Similaridade de Casos - IABS Multitenant SaaS

Compara o caso atual (IDCase) com casos históricos do TOOL_Corpus_v3.py,
calcula similaridade entre embeddings e retorna:
 - Casos similares (IDCases)
 - Resolução do juiz anterior
 - Link de acesso completo ao caso histórico

Melhorias futuras: integração com Bedrock e SageMaker, fine-tuning incremental,
cache inteligente por TenantID e ProcessType.
"""

import boto3
import json
import os
import logging
import numpy as np
from botocore.exceptions import ClientError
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
dynamodb = boto3.resource("dynamodb")
opensearch = boto3.client("opensearchserverless")

# Nome da tabela e índice
CORPUS_TABLE = os.getenv("CORPUS_TABLE", "IABS_Corpus_v3")
CASE_LINK_BASE = os.getenv("CASE_LINK_BASE", "https://iabs.app/cases/")
OPENSEARCH_INDEX = os.getenv("OPENSEARCH_INDEX", "iabs_corpus_embeddings")

# ==============================
# FUNÇÃO AUXILIAR: cálculo de similaridade coseno
# ==============================
def cosine_similarity(vec1: List[float], vec2: List[float]) -> float:
    """Calcula a similaridade de cosseno entre dois vetores numéricos."""
    a, b = np.array(vec1), np.array(vec2)
    return float(np.dot(a, b) / (np.linalg.norm(a) * np.linalg.norm(b)))

# ==============================
# FUNÇÃO: Buscar embeddings no OpenSearch
# ==============================
def fetch_corpus_embeddings(tenant_id: str, process_type: str) -> List[Dict[str, Any]]:
    """
    Recupera os embeddings históricos do Tenant e Tipo de Processo.
    Retorna lista de dicionários com IDCase, embedding_vector, resolução e metadados.
    """
    try:
        response = opensearch.search(
            indexName=OPENSEARCH_INDEX,
            query={
                "filter": {
                    "and": [
                        {"term": {"TenantID": tenant_id}},
                        {"term": {"ProcessType": process_type}}
                    ]
                }
            }
        )
        results = [
            {
                "IDCase": hit["_source"]["IDCase"],
                "embedding_vector": hit["_source"]["embedding_vector"],
                "resolution": hit["_source"].get("resolution", "N/A"),
                "link": f"{CASE_LINK_BASE}{hit['_source']['IDCase']}"
            }
            for hit in response["hits"]["hits"]
        ]
        return results
    except ClientError as e:
        logger.error(f"Erro ao buscar embeddings no OpenSearch: {e}")
        return []

# ==============================
# FUNÇÃO: Calcular similaridades
# ==============================
def calculate_similarities(current_embedding: List[float], corpus_data: List[Dict[str, Any]], threshold: float) -> List[Dict[str, Any]]:
    """
    Calcula a similaridade entre o embedding atual e os embeddings históricos.
    Retorna apenas casos com similaridade >= threshold.
    """
    results = []
    for case in corpus_data:
        similarity = cosine_similarity(current_embedding, case["embedding_vector"])
        if similarity >= threshold:
            results.append({
                "IDCase": case["IDCase"],
                "SimilarityScore": round(similarity, 4),
                "Resolution": case["resolution"],
                "Link": case["link"]
            })
    # Ordena resultados por maior similaridade
    return sorted(results, key=lambda x: x["SimilarityScore"], reverse=True)

# ==============================
# FUNÇÃO PRINCIPAL (Lambda Handler)
# ==============================
def lambda_handler(event, context):
    """
    Handler principal do Lambda - IABS Multitenant SaaS
    Espera parâmetros no formato do StepFunction 2STE:
    {
      "TenantID": "TJ-SP",
      "CaseID": "1234",
      "ProcessType": "Judicial",
      "Embedding": [0.1, 0.23, ...],
      "SimilarityThreshold": 0.85
    }
    """
    try:
        tenant_id = event.get("TenantID")
        case_id = event.get("CaseID")
        process_type = event.get("ProcessType")
        current_embedding = event.get("Embedding", [])
        threshold = float(event.get("SimilarityThreshold", 0.85))

        logger.info(f"Comparando IDCase={case_id}, Tenant={tenant_id}, Tipo={process_type}")

        # Busca embeddings anteriores
        corpus_data = fetch_corpus_embeddings(tenant_id, process_type)

        if not corpus_data:
            return {"status": "NoHistoricalData", "message": "Nenhum caso histórico encontrado."}

        # Calcula similaridade
        similar_cases = calculate_similarities(current_embedding, corpus_data, threshold)

        # Monta resultado final
        result = {
            "TenantID": tenant_id,
            "CaseID": case_id,
            "ProcessType": process_type,
            "Threshold": threshold,
            "SimilarCasesCount": len(similar_cases),
            "SimilarCases": similar_cases,
            "Timestamp": datetime.utcnow().isoformat()
        }

        # (Opcional) Persistência no DynamoDB
        try:
            table = dynamodb.Table(CORPUS_TABLE)
            table.put_item(Item=json.loads(json.dumps(result), parse_float=Decimal))
        except ClientError as e:
            logger.warning(f"Falha ao gravar resultado no DynamoDB: {e}")

        return result

    except Exception as e:
        logger.error(f"Erro geral no TOOL_Similarity_v1: {e}")
        return {"status": "Error", "message": str(e)}

# ==============================
# MELHORIAS FUTURAS
# ==============================
"""
1. Implementar cache de embeddings por TenantID (para evitar nova busca no OpenSearch em chamadas repetidas).
2. Integrar com Amazon Bedrock para geração de embeddings dinâmicos.
3. Permitir aprendizado contínuo: casos novos alimentam o corpus automaticamente.
4. Criar trigger SNS ao encontrar similaridade > 0.95 para revisão automática do juiz ou IA.
5. Armazenar métricas agregadas no DynamoDB (média de similaridades por Tenant).
"""
if __name__ == "__main__":
    # Teste local simples
    test_event = {
        "TenantID": "TJ-SP",
        "CaseID": "1234",
        "ProcessType": "Judicial",
        "Embedding": [0.1, 0.2, 0.3, 0.4, 0.5],
        "SimilarityThreshold": 0.85
    }
    print(lambda_handler(test_event, None))     