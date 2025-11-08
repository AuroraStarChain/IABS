 #!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_Similarity_v2.py
Módulo de Similaridade de Casos Avançado - IABS Multitenant SaaS

Funcionalidades:
1. Extrai contexto jurídico usando BERTimbau (pré-processamento e validação semântica).
2. Gera embeddings dinâmicos com Amazon Bedrock (Titan Embedding G1 ou outro modelo).
3. Calcula similaridade com casos históricos do OpenSearch.
4. Retorna casos similares, resolução anterior, link e justificativa explicativa.
5. Compatível com Step Functions 2STE (multi-tenant).

Melhorias futuras: cache inteligente, aprendizagem contínua, trigger SNS para similaridade alta.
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
dynamodb = boto3.resource("dynamodb")  # DynamoDB para armazenamento de resultados
opensearch = boto3.client("opensearchserverless")  # OpenSearch para embeddings históricos
bedrock = boto3.client("bedrock-runtime")  # Bedrock para gerar embeddings dinâmicos
sagemaker = boto3.client("sagemaker-runtime")  # SageMaker para BERTimbau

# ==============================
# VARIÁVEIS DE AMBIENTE
# ==============================
CORPUS_TABLE = os.getenv("CORPUS_TABLE", "IABS_Corpus_v3")  # tabela DynamoDB
CASE_LINK_BASE = os.getenv("CASE_LINK_BASE", "https://iabs.app/cases/")  # link base
OPENSEARCH_INDEX = os.getenv("OPENSEARCH_INDEX", "iabs_corpus_embeddings")  # índice OpenSearch
BERTIMBAU_ENDPOINT = os.getenv("BERTIMBAU_ENDPOINT", "iabs-bertimbau-endpoint")  # endpoint SageMaker

# ==============================
# FUNÇÃO AUXILIAR: similaridade coseno
# ==============================
def cosine_similarity(vec1: List[float], vec2: List[float]) -> float:
    """Calcula a similaridade de cosseno entre dois vetores numéricos."""
    a, b = np.array(vec1), np.array(vec2)
    return float(np.dot(a, b) / (np.linalg.norm(a) * np.linalg.norm(b)))

# ==============================
# FUNÇÃO: Pré-processamento com BERTimbau
# ==============================
def preprocess_text_with_bertimbau(text: str) -> str:
    """
    Envia o texto ao endpoint SageMaker BERTimbau para extrair
    sentenças-chave e contexto jurídico relevante.
    Retorna texto resumido/normalizado para embedding.
    """
    try:
        response = sagemaker.invoke_endpoint(
            EndpointName=BERTIMBAU_ENDPOINT,
            ContentType="application/json",
            Body=json.dumps({"text": text})
        )
        result = json.loads(response['Body'].read())
        # Retorna o texto processado pelo BERTimbau
        return result.get("processed_text", text)
    except ClientError as e:
        logger.warning(f"Falha no pré-processamento BERTimbau: {e}")
        return text  # fallback: texto original

# ==============================
# FUNÇÃO: Geração dinâmica de embedding com Bedrock
# ==============================
def generate_embedding_with_bedrock(text: str) -> List[float]:
    """
    Gera embedding do texto usando Amazon Bedrock.
    """
    try:
        response = bedrock.invoke_model(
            modelId=os.getenv("BEDROCK_MODEL_ID", "titan-embedding-g1"),
            contentType="application/json",
            body=json.dumps({"input_text": text})
        )
        body = json.loads(response['body'])
        return body.get("embedding", [])
    except ClientError as e:
        logger.error(f"Erro ao gerar embedding no Bedrock: {e}")
        return []

# ==============================
# FUNÇÃO: Buscar embeddings históricos no OpenSearch
# ==============================
def fetch_corpus_embeddings(tenant_id: str, process_type: str) -> List[Dict[str, Any]]:
    """
    Recupera embeddings históricos para TenantID e ProcessType.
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
    Calcula similaridade coseno entre embedding atual e embeddings históricos.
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

        logger.info(f"Processando IDCase={case_id}, Tenant={tenant_id}, Tipo={process_type}")

        # 1️⃣ Pré-processamento com BERTimbau
        processed_text = preprocess_text_with_bertimbau(text)

        # 2️⃣ Geração de embedding com Bedrock
        current_embedding = generate_embedding_with_bedrock(processed_text)

        # 3️⃣ Recupera embeddings históricos
        corpus_data = fetch_corpus_embeddings(tenant_id, process_type)

        if not corpus_data:
            return {"status": "NoHistoricalData", "message": "Nenhum caso histórico encontrado."}

        # 4️⃣ Calcula similaridades
        similar_cases = calculate_similarities(current_embedding, corpus_data, threshold)

        # 5️⃣ Monta resultado final
        result = {
            "TenantID": tenant_id,
            "CaseID": case_id,
            "ProcessType": process_type,
            "Threshold": threshold,
            "SimilarCasesCount": len(similar_cases),
            "SimilarCases": similar_cases,
            "Timestamp": datetime.utcnow().isoformat()
        }

        # 6️⃣ Persistência no DynamoDB
        try:
            table = dynamodb.Table(CORPUS_TABLE)
            table.put_item(Item=json.loads(json.dumps(result), parse_float=Decimal))
        except ClientError as e:
            logger.warning(f"Falha ao gravar resultado no DynamoDB: {e}")

        return result

    except Exception as e:
        logger.error(f"Erro geral no TOOL_Similarity_v2: {e}")
        return {"status": "Error", "message": str(e)}

# ==============================
# MELHORIAS FUTURAS
# ==============================
"""
1. Cache inteligente de embeddings para chamadas repetidas por TenantID/ProcessType.
2. Aprendizado contínuo: casos novos atualizam corpus automaticamente.
3. Trigger SNS ao encontrar similaridade > 0.95 para revisão automática.
4. Integração direta com Bedrock e BERTimbau para embeddings dinâmicos + validação semântica.
5. Métricas agregadas no DynamoDB (ex.: média de similaridade por tenant e tipo de processo).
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