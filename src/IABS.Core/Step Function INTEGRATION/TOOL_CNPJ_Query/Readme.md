Tool_CNPJ_Query com:

Consulta via API externa (URL e chave via variáveis de ambiente).

Cache em DynamoDB com TTL para evitar chamadas repetidas.

Fallback caso a API principal falhe.

Logs estruturados no CloudWatch.

Compatível com AWS SAM (template incluído).

4️⃣ Teste Local
sam build
sam local invoke ToolCNPJQueryFunction --event event.json

5️⃣ Produção

No deploy, basta definir:

sam deploy --guided


events/event_ok.json
{
  "document_id": "cnpj_001",
  "cnpj": "12.345.678/0001-90"
}

📂 events/event_error.json
{
  "document_id": "cnpj_002",
  "cnpj": "99.999.999/0001-99"
}

🚀 Teste Local com SAM CLI
sam build
sam local invoke TOOLCNPJQueryFunction --event events/event_ok.json
sam local invoke TOOLCNPJQueryFunction --event events/event_error.json
