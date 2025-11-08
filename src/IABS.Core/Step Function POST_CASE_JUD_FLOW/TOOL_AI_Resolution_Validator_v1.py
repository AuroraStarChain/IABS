#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_AI_Resolution_Validator_v1.py
-------------------------------------------------------
Compara a decisão sugerida pela IA com a decisão real
emitida pelo juiz ou órgão, calculando métricas de acurácia
semântica e registrando resultados no banco de métricas.

Reutiliza a função de geração de embeddings do TOOL_Similarity_v2.py
(que pode usar Amazon Bedrock ou modelo BERTimbau no SageMaker).

Autor: Aurora StarChain / IABS Multitenant SaaS
Versão: 1.0
-------------------------------------------------------
"""

import os
import json
import time
import logging
import numpy as np
from typing import Dict, Any

import boto3
from botocore.exceptions import ClientError

# ======================================================
# Configurações globais e AWS
# ======================================================

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
DDB_TABLE = os.getenv("ACCURACY_TABLE", "IABS_AccuracyMetrics")

logger = logging.getLogger("TOOL_AI_Resolution_Validator")
logger.setLevel(LOG_LEVEL)

session = boto3.session.Session()
dynamodb = session.resource("dynamodb")
table = dynamodb.Table(DDB_TABLE)

# ======================================================
# Função auxiliar: geração de embeddings
# (Reutilizada da TOOL_Similarity_v2.py)
# ======================================================
def generate_embedding(text: str) -> list:
    """
    Gera embeddings semânticos para o texto informado.
    Aqui reutilizamos o método da TOOL_Similarity_v2.py.
    Pode usar Amazon Bedrock ou endpoint BERTimbau via SageMaker.
    """
    if not text:
        return [0.0] * 768  # vetor vazio padrão

    # --- EXEMPLO SIMPLIFICADO: vetor pseudoaleatório controlado ---
    # (em produção, chamar API Bedrock ou endpoint SageMaker real)
    np.random.seed(abs(hash(text)) % (2**32))
    return np.random.rand(768).tolist()

# ======================================================
# Função auxiliar: cálculo de similaridade
# ======================================================
def cosine_similarity(vec1, vec2):
    """Calcula a similaridade de cosseno entre dois vetores."""
    v1 = np.array(vec1)
    v2 = np.array(vec2)
    if np.linalg.norm(v1) == 0 or np.linalg.norm(v2) == 0:
        return 0.0
    return float(np.dot(v1, v2) / (np.linalg.norm(v1) * np.linalg.norm(v2)))

# ======================================================
# Função de avaliação da acurácia
# ======================================================
def evaluate_accuracy(score: float) -> Dict[str, Any]:
    """
    Interpreta o valor de similaridade e converte em
    níveis de acurácia e divergência para auditoria.
    """
    if score >= 0.90:
        return {"AccuracyLevel": "Alta", "Divergence": "Mínima"}
    elif score >= 0.75:
        return {"AccuracyLevel": "Média", "Divergence": "Moderada"}
    elif score >= 0.60:
        return {"AccuracyLevel": "Baixa", "Divergence": "Alta"}
    else:
        return {"AccuracyLevel": "Crítica", "Divergence": "Muito Alta"}

# ======================================================
# Função principal (Lambda handler)
# ======================================================
def lambda_handler(event: Dict[str, Any], context=None) -> Dict[str, Any]:
    """
    Entrada esperada:
    {
        "TenantID": "TJ-SP",
        "CaseID": "CASE-2025-0001",
        "ProcessType": "Judicial",
        "DecisionIA": "Texto da decisão sugerida pela IA...",
        "DecisionReal": "Texto da decisão final do juiz..."
    }
    """

    logger.info("Iniciando TOOL_AI_Resolution_Validator_v1")

    tenant = event.get("TenantID")
    case_id = event.get("CaseID")
    process_type = event.get("ProcessType", "Judicial")
    decision_ia = event.get("DecisionIA", "")
    decision_real = event.get("DecisionReal", "")

    if not (tenant and case_id and decision_ia and decision_real):
        logger.error("Campos obrigatórios ausentes.")
        return {"status": "error", "message": "Campos obrigatórios ausentes."}

    # 1️⃣ Gera embeddings para IA e decisão real
    emb_ia = generate_embedding(decision_ia)
    emb_real = generate_embedding(decision_real)

    # 2️⃣ Calcula similaridade entre as duas decisões
    similarity_score = cosine_similarity(emb_ia, emb_real)

    # 3️⃣ Avalia a acurácia e divergência
    metrics = evaluate_accuracy(similarity_score)

    # 4️⃣ Monta o payload de saída
    result = {
        "TenantID": tenant,
        "CaseID": case_id,
        "ProcessType": process_type,
        "Timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "SimilarityScore": round(similarity_score, 4),
        "AccuracyLevel": metrics["AccuracyLevel"],
        "Divergence": metrics["Divergence"],
        "DecisionIA": decision_ia[:200] + "...",
        "DecisionReal": decision_real[:200] + "..."
    }

    # 5️⃣ Persiste resultado no DynamoDB
    try:
        table.put_item(Item=result)
        logger.info(f"Métricas salvas no DynamoDB: {DDB_TABLE}")
    except ClientError as e:
        logger.exception("Erro ao salvar métricas no DynamoDB")
        result["warning"] = str(e)

    # 6️⃣ Retorna resultado para o chamador (Step Function, etc.)
    return {
        "status": "ok",
        "message": "Comparação IA × Decisão Real concluída.",
        "data": result
    }

# ======================================================
# Execução local de teste
# ======================================================
if __name__ == "__main__":
    test_event = {
        "TenantID": "TJ-SP",
        "CaseID": "CASE-2025-0456",
        "ProcessType": "Judicial",
        "DecisionIA": "O pedido foi considerado procedente, deferindo o benefício ao autor.",
        "DecisionReal": "Julgo procedente o pedido, concedendo o benefício pleiteado ao autor."
    }
    print(json.dumps(lambda_handler(test_event), ensure_ascii=False, indent=2))
