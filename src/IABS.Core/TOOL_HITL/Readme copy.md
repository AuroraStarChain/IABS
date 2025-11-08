Como essa integração funciona
Etapa	Descrição
1️⃣	TOOL_HITL_v2.py envia o documento revisado e auditado ao TOOL_Corpus (SNS + Bedrock KB).
2️⃣	IABS_LEX consulta o Corpus Jurídico Inteligente, retornando casos similares por embeddings.
3️⃣	O modelo Bedrock (Claude / Titan) gera sugestão textual de sentença, despacho ou parecer.
4️⃣	A sugestão é retornada via endpoint FastAPI ou Lambda handler.

Exemplo de chamada (modo simulado)
curl http://127.0.0.1:8000/tenants/TJ-SP/cases/JUD-2025-0001/suggestions/sentence

🔸 Resposta simulada:
{
  "type": "SentencaSimulada",
  "summary": "Com base em casos similares, sugere-se julgar procedente o pedido principal.",
  "references": [
    {"case_id": "JUD-2024-0012", "label": "RecursoApelacao", "confidence": 0.91},
    {"case_id": "JUD-2023-0456", "label": "SentencaProcedente", "confidence": 0.88}
  ]
}

🔒 Benefícios técnicos e estratégicos
Dimensão	Valor agregado
IA Jurídica	Geração automática de rascunhos de sentença e parecer.
Integração total AWS	Bedrock + SNS + QLDB + Corpus jurídico versionado.
Reaproveitamento cognitivo	Usa decisões anteriores indexadas via TOOL_Corpus.
Auditabilidade	Sugestão vinculada ao caso e registrada com timestamp.