import os
import json
import logging
import boto3


logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


# Cliente do runtime de agentes/KB (pode variar por SDK). Usamos retrieve genérico.
_bedrock_agent_runtime = boto3.client('bedrock-agent-runtime')




def _to_filter_clauses(filters: dict):
"""Converte dict de filtros de metadados (IDTenant/IDCase/IDDocument) em estrutura
de filtros simples para a API de retrieve. Ajuste conforme schema da KB.
"""
clauses = []
for k, v in (filters or {}).items():
if v and v != 'unknown':
clauses.append({
'key': k,
'operator': 'EQUALS',
'value': str(v)
})
return clauses




def retrieve_from_kb(kb_id: str, query: str, filters: dict = None):
"""Busca trechos relevantes no Bedrock Knowledge Base.
Retorna (hits, error_message)
"""
try:
if not kb_id:
return None, 'BEDROCK_KB_ID ausente'


meta_filters = _to_filter_clauses(filters)
logger.info('[KB] retrieve: kb=%s query="%s" filters=%s', kb_id, query, meta_filters)


resp = _bedrock_agent_runtime.retrieve(
knowledgeBaseId=kb_id,
retrievalQuery={ 'text': query },
retrievalConfiguration={
'vectorSearchConfiguration': {
'numberOfResults': 6
}
},
nextToken=None, # paginação opcional
filters={ 'andAll': meta_filters } if meta_filters else None
)


# Normaliza hits em lista simples de {source, text, score, metadata}
results = []
for hit in resp.get('retrievalResults', []):
content = hit.get('content', {})
text = content.get('text') or content.get('excerpt') or ''
results.append({
'text': text,
'score': hit.get('score'),
'metadata': hit.get('metadata', {}),
'location': hit.get('location', {})
})


return results, None


except Exception as e:
logger.exception('KB retrieve failed')
return None, str(e)
