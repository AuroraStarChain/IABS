aimport json


def lambda_handler(event, context):
try:
tenant = event.get('IDTenant', 'unknown')
case_id = event.get('IDCase', 'unknown')
doc_id = event.get('IDDocument', 'unknown')
question = event.get('question') or 'Resuma e aponte riscos jurídicos.'
document_text = event.get('document_text', '')


# === Thought 1: preciso de contexto do KB por Tenant/Case/Doc e da pergunta ===
kb_hits, kb_error = retrieve_from_kb(
kb_id=BEDROCK_KB_ID,
query=question,
filters={
'IDTenant': tenant,
'IDCase': case_id,
'IDDocument': doc_id
}
)


# === Thought 2: para labeling fino, chamo BERTimbau (se houver texto) ===
bert_labels, bert_error = None, None
if document_text:
bert_labels, bert_error = run_bertimbau_ner(text=document_text)


# === Thought 3: peço ao Claude a resposta jurídico-inteligente com base no contexto recuperado ===
answer, reasoning, llm_error = ask_claude(
model_id=CLAUDE_MODEL_ID,
question=question,
context_chunks=kb_hits or [],
ner_labels=bert_labels or {}
)


mock = bool(kb_error or llm_error)
body = {
'mock': mock,
'IDTenant': tenant,
'IDCase': case_id,
'IDDocument': doc_id,
'question': question,
'answer': answer,
'reasoning': reasoning,
'context_used': kb_hits,
'ner_labels': bert_labels,
'errors': {
'kb': kb_error,
'llm': llm_error,
'bert': bert_error
}
}
return build_response(200, body)


except Exception as e:
logger.exception('Unhandled error in ReAct agent')
# Fallback MOCK total
return build_response(500, {
'mock': True,
'message': 'Falha geral no agente. Retornando resposta simulada.',
'answer': 'Resposta simulada: devido a erro, recomendamos revisão das cláusulas de penalidade e prazos.',
'reasoning': 'Simulação por falha de integração.',
})