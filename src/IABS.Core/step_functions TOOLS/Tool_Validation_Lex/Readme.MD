Exemplo de Entrada
json
{  "query": "Qual o prazo de manifestação do réu?",
  "document_type": "Contestação"}
✅ Exemplo de Saída
json{
  "statusCode": 200,
  "query": "Qual o prazo de manifestação do réu?",
  "document_type": "Contestação",
  "answer": "De acordo com o artigo 335 do CPC, o réu tem 15 dias úteis...",
  "citations": ["base_legal_cpc_335.txt", "jurisprudencia_stj_2020.pdf"]}
Pré-requisitos AWS:
Ter configurado uma Knowledge Base no Amazon Bedrock
Ter dados jurídicos embeddeds carregados (PDFs, textos, normas)
Definido o knowledgeBaseId e o modelArn do Claude/Titan

OFFLINE_MODE=true sam local invoke ToolValidationLexFunction --event tool_validation_lex/event.json
Com isso:

OFFLINE_MODE=true → Usa resposta simulada (rápido, sem custo).

OFFLINE_MODE=false (ou não definido) → Chama o Claude/Titan via Bedrock.