#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_CaseAccumulator.py (v2)
--------------------------------
IABS Multitenant SaaS - Acumulador de Casos com busca semântica (OpenSearch)

Função: Consolida casos por Tenant + Âmbito (3 letras iniciais do CaseID)
       integrando consultas textuais (DynamoDB) e semânticas (OpenSearch).
"""

import boto3
import json
import uuid
import logging
import os
from datetime import datetime
from botocore.exceptions import ClientError
from opensearchpy import OpenSearch, RequestsHttpConnection

# ==========================
# CONFIGURAÇÕES INICIAIS
# ==========================
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# DynamoDB
dynamodb = boto3.resource("dynamodb")
TABLE_NAME = os.getenv("CASES_TABLE", "Cases")

# OpenSearch
OPENSEARCH_HOST = os.getenv("OPENSEARCH_HOST", "https://search-iabs-domain.region.es.amazonaws.com")
opensearch_client = OpenSearch(
    hosts=[{"host": OPENSEARCH_HOST.replace("https://", ""), "port": 443}],
    http_auth=(os.getenv("OS_USER"), os.getenv("OS_PASS")),
    use_ssl=True,
    verify_certs=True,
    connection_class=RequestsHttpConnection
)

# ==========================
# FUNÇÃO PRINCIPAL
# ==========================
def lambda_handler(event, context):
    """
    Lambda Handler: orquestra o processo de acumulação de casos.
    """
    logger.info(f"Evento recebido: {json.dumps(event)}")

    tenant_id = event.get("tenant_id")
    case_id = event.get("case_id")
    metadata = event.get("metadata", {})

    if not tenant_id or not case_id:
        raise ValueError("Parâmetros obrigatórios ausentes: tenant_id e case_id")

    scope = case_id[:3].upper()
    subject = metadata.get("subject", "")
    party_main = metadata.get("party_main", "")

    table = dynamodb.Table(TABLE_NAME)
    existing_cases = query_cases_by_scope(table, tenant_id, scope)

    # ==========================
    # BUSCA SEMÂNTICA NO OPENSEARCH
    # ==========================
    semantic_results = search_similar_cases_opensearch(tenant_id, subject, threshold=0.75)
    similar_cases = merge_similar(existing_cases, semantic_results, party_main)

    # ==========================
    # AGRUPAMENTO E ATUALIZAÇÃO
    # ==========================
    if similar_cases:
        case_group_id = similar_cases[0].get("case_group_id")
        logger.info(f"Casos similares encontrados. Atualizando grupo {case_group_id}.")
    else:
        case_group_id = f"{scope}-GRP-{str(uuid.uuid4())[:8].upper()}"
        logger.info(f"Nenhum similar encontrado. Criando novo grupo {case_group_id}.")

    # Atualiza registro no DynamoDB
    update_case_record(table, tenant_id, case_id, case_group_id, metadata)

    # Indexa novo caso no OpenSearch
    index_case_in_opensearch(tenant_id, case_id, metadata)

    response = {
        "tenant_id": tenant_id,
        "scope": scope,
        "case_group_id": case_group_id,
        "cases_accumulated": [case_id] + [c["case_id"] for c in similar_cases],
        "timestamp": datetime.utcnow().isoformat() + "Z"
    }

    logger.info(f"Resposta final: {json.dumps(response)}")
    return response


# ==========================
# FUNÇÕES AUXILIARES
# ==========================
def query_cases_by_scope(table, tenant_id, scope):
    """Busca casos existentes no mesmo Tenant e Âmbito (DynamoDB)."""
    try:
        resp = table.query(
            KeyConditionExpression="tenant_id = :t AND begins_with(case_id, :s)",
            ExpressionAttributeValues={":t": tenant_id, ":s": scope}
        )
        return resp.get("Items", [])
    except ClientError as e:
        logger.error(f"Erro ao consultar DynamoDB: {e}")
        return []


def search_similar_cases_opensearch(tenant_id, subject, threshold=0.75):
    """Executa busca semântica no OpenSearch."""
    try:
        query = {
            "query": {
                "bool": {
                    "must": [
                        {"match": {"metadata.subject": subject}}
                    ],
                    "filter": [{"term": {"tenant_id.keyword": tenant_id}}]
                }
            }
        }
        resp = opensearch_client.search(index="cases-index", body=query)
        hits = resp.get("hits", {}).get("hits", [])
        return [
            {"case_id": h["_source"]["case_id"], "score": h["_score"]}
            for h in hits if h["_score"] >= threshold
        ]
    except Exception as e:
        logger.warning(f"Erro ao buscar no OpenSearch: {e}")
        return []


def merge_similar(existing_cases, semantic_results, party_main):
    """Combina resultados de DynamoDB e OpenSearch."""
    case_ids = {r["case_id"] for r in semantic_results}
    combined = [c for c in existing_cases if c["case_id"] in case_ids]
    # filtro adicional: mesma parte principal
    return [c for c in combined if c.get("metadata", {}).get("party_main", "").lower() == party_main.lower()]


def update_case_record(table, tenant_id, case_id, case_group_id, metadata):
    """Atualiza ou cria caso no DynamoDB."""
    try:
        table.put_item(
            Item={
                "tenant_id": tenant_id,
                "case_id": case_id,
                "case_group_id": case_group_id,
                "metadata": metadata,
                "updated_at": datetime.utcnow().isoformat() + "Z"
            }
        )
        logger.info(f"Caso {case_id} registrado no grupo {case_group_id}.")
    except ClientError as e:
        logger.error(f"Erro ao atualizar caso {case_id}: {e}")


def index_case_in_opensearch(tenant_id, case_id, metadata):
    """Indexa o caso no OpenSearch."""
    try:
        doc = {
            "tenant_id": tenant_id,
            "case_id": case_id,
            "metadata": metadata,
            "timestamp": datetime.utcnow().isoformat() + "Z"
        }
        opensearch_client.index(index="cases-index", id=f"{tenant_id}-{case_id}", body=doc)
        logger.info(f"Caso {case_id} indexado no OpenSearch.")
    except Exception as e:
        logger.warning(f"Falha ao indexar {case_id} no OpenSearch: {e}")
# ==========================#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_CaseAccumulator.py (v2)
--------------------------------
IABS Multitenant SaaS - Acumulador de Casos com busca semântica (OpenSearch)

Função: Consolida casos por Tenant + Âmbito (3 letras iniciais do CaseID)
       integrando consultas textuais (DynamoDB) e semânticas (OpenSearch).
"""

import boto3
import json
import uuid
import logging
import os
from datetime import datetime
from botocore.exceptions import ClientError
from opensearchpy import OpenSearch, RequestsHttpConnection

# ==========================
# CONFIGURAÇÕES INICIAIS
# ==========================
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# DynamoDB
dynamodb = boto3.resource("dynamodb")
TABLE_NAME = os.getenv("CASES_TABLE", "Cases")

# OpenSearch
OPENSEARCH_HOST = os.getenv("OPENSEARCH_HOST", "https://search-iabs-domain.region.es.amazonaws.com")
opensearch_client = OpenSearch(
    hosts=[{"host": OPENSEARCH_HOST.replace("https://", ""), "port": 443}],
    http_auth=(os.getenv("OS_USER"), os.getenv("OS_PASS")),
    use_ssl=True,
    verify_certs=True,
    connection_class=RequestsHttpConnection
)

# ==========================
# FUNÇÃO PRINCIPAL
# ==========================
def lambda_handler(event, context):
    """
    Lambda Handler: orquestra o processo de acumulação de casos.
    """
    logger.info(f"Evento recebido: {json.dumps(event)}")

    tenant_id = event.get("tenant_id")
    case_id = event.get("case_id")
    metadata = event.get("metadata", {})

    if not tenant_id or not case_id:
        raise ValueError("Parâmetros obrigatórios ausentes: tenant_id e case_id")

    scope = case_id[:3].upper()
    subject = metadata.get("subject", "")
    party_main = metadata.get("party_main", "")

    table = dynamodb.Table(TABLE_NAME)
    existing_cases = query_cases_by_scope(table, tenant_id, scope)

    # ==========================
    # BUSCA SEMÂNTICA NO OPENSEARCH
    # ==========================
    semantic_results = search_similar_cases_opensearch(tenant_id, subject, threshold=0.75)
    similar_cases = merge_similar(existing_cases, semantic_results, party_main)

    # ==========================
    # AGRUPAMENTO E ATUALIZAÇÃO
    # ==========================
    if similar_cases:
        case_group_id = similar_cases[0].get("case_group_id")
        logger.info(f"Casos similares encontrados. Atualizando grupo {case_group_id}.")
    else:
        case_group_id = f"{scope}-GRP-{str(uuid.uuid4())[:8].upper()}"
        logger.info(f"Nenhum similar encontrado. Criando novo grupo {case_group_id}.")

    # Atualiza registro no DynamoDB
    update_case_record(table, tenant_id, case_id, case_group_id, metadata)

    # Indexa novo caso no OpenSearch
    index_case_in_opensearch(tenant_id, case_id, metadata)

    response = {
        "tenant_id": tenant_id,
        "scope": scope,
        "case_group_id": case_group_id,
        "cases_accumulated": [case_id] + [c["case_id"] for c in similar_cases],
        "timestamp": datetime.utcnow().isoformat() + "Z"
    }

    logger.info(f"Resposta final: {json.dumps(response)}")
    return response


# ==========================
# FUNÇÕES AUXILIARES
# ==========================
def query_cases_by_scope(table, tenant_id, scope):
    """Busca casos existentes no mesmo Tenant e Âmbito (DynamoDB)."""
    try:
        resp = table.query(
            KeyConditionExpression="tenant_id = :t AND begins_with(case_id, :s)",
            ExpressionAttributeValues={":t": tenant_id, ":s": scope}
        )
        return resp.get("Items", [])
    except ClientError as e:
        logger.error(f"Erro ao consultar DynamoDB: {e}")
        return []


def search_similar_cases_opensearch(tenant_id, subject, threshold=0.75):
    """Executa busca semântica no OpenSearch."""
    try:
        query = {
            "query": {
                "bool": {
                    "must": [
                        {"match": {"metadata.subject": subject}}
                    ],
                    "filter": [{"term": {"tenant_id.keyword": tenant_id}}]
                }
            }
        }
        resp = opensearch_client.search(index="cases-index", body=query)
        hits = resp.get("hits", {}).get("hits", [])
        return [
            {"case_id": h["_source"]["case_id"], "score": h["_score"]}
            for h in hits if h["_score"] >= threshold
        ]
    except Exception as e:
        logger.warning(f"Erro ao buscar no OpenSearch: {e}")
        return []


def merge_similar(existing_cases, semantic_results, party_main):
    """Combina resultados de DynamoDB e OpenSearch."""
    case_ids = {r["case_id"] for r in semantic_results}
    combined = [c for c in existing_cases if c["case_id"] in case_ids]
    # filtro adicional: mesma parte principal
    return [c for c in combined if c.get("metadata", {}).get("party_main", "").lower() == party_main.lower()]


def update_case_record(table, tenant_id, case_id, case_group_id, metadata):
    """Atualiza ou cria caso no DynamoDB."""
    try:
        table.put_item(
            Item={
                "tenant_id": tenant_id,
                "case_id": case_id,
                "case_group_id": case_group_id,
                "metadata": metadata,
                "updated_at": datetime.utcnow().isoformat() + "Z"
            }
        )
        logger.info(f"Caso {case_id} registrado no grupo {case_group_id}.")
    except ClientError as e:
        logger.error(f"Erro ao atualizar caso {case_id}: {e}")


def index_case_in_opensearch(tenant_id, case_id, metadata):
    """Indexa o caso no OpenSearch."""
    try:
        doc = {
            "tenant_id": tenant_id,
            "case_id": case_id,
            "metadata": metadata,
            "timestamp": datetime.utcnow().isoformat() + "Z"
        }
        opensearch_client.index(index="cases-index", id=f"{tenant_id}-{case_id}", body=doc)
        logger.info(f"Caso {case_id} indexado no OpenSearch.")
    except Exception as e:
        logger.warning(f"Falha ao indexar {case_id} no OpenSearch: {e}")
def _get_closed_cases(tenant: str, process_type: str) -> List[Dict]:
    """Busca casos fechados do mesmo tipo para comparação."""
    table = dynamodb.Table(DDB_TABLE_CASES)
    # Em ambiente real, utilizar GSI: ProcessType + Status = 'Closed'
    try:
        resp = table.scan(
            FilterExpression="ProcessType = :t and #st = :s",
            ExpressionAttributeNames={"#st": "Status"},
            ExpressionAttributeValues={":t": process_type, ":s": "Closed"}
        )
        return resp.get("Items", [])
    except Exception:
        return []       
    