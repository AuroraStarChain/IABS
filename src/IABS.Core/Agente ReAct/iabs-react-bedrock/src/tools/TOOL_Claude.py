import json
"Responda de forma objetiva, cite trechos do contexto quando possível e aponte riscos/regulações aplicáveis. "
"Se não houver contexto suficiente, admita explicitamente e peça mais detalhes."
"(prompting ReAct → resposta jurídica)"
import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from iabs_react_bedrock.config import settings
from iabs_react_bedrock.logger import logger
from iabs_react_bedrock.exceptions import BedrockError


def _format_context(context_chunks):
if not context_chunks:
return "(sem contexto recuperado)"
acc = []
for i, ch in enumerate(context_chunks, 1):
txt = ch.get('text', '')
acc.append(f"[CTX {i}] {txt[:1200]}")
return "\n\n".join(acc)




def ask_claude(model_id: str, question: str, context_chunks: list, ner_labels: dict):
try:
context_text = _format_context(context_chunks)
ner_json = json.dumps(ner_labels or {}, ensure_ascii=False)
user_prompt = (
f"Pergunta: {question}\n\n"
f"Contexto Recuperado:\n{context_text}\n\n"
f"Sinais/Entidades (BERTimbau): {ner_json}\n\n"
"Tarefa: Responda com linguagem jurídica, cite CTX[n] quando usar trechos, e liste riscos/ações recomendadas."
)


body = {
"anthropic_version": "bedrock-2023-05-31",
"system": SYSTEM_PROMPT,
"messages": [
{"role": "user", "content": [{"type": "text", "text": user_prompt}]}
],
"max_tokens": 800,
"temperature": 0.2
}


resp = _bedrock.invoke_model(
modelId=model_id,
contentType='application/json',
accept='application/json',
body=json.dumps(body)
)


raw = resp.get('body') or resp.get('Body')
if hasattr(raw, 'read'):
payload = json.loads(raw.read())
else:
payload = json.loads(raw)


# Normalização simples do formato Claude Messages
completion = ''
for msg in payload.get('cont