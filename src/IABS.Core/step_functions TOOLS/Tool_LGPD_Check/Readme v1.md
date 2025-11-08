Tool_LGPD_Check.py incluindo as melhorias que discutimos:

✅ Busca automática do conteúdo do documento no S3 se o campo text não vier no evento (usando S3Key).

✅ Validação de schema básico (CaseID, TenantID, DocumentID, S3Key).

✅ Fallback regex para detecção de CPF, CNPJ, e-mail, telefone quando o Comprehend não estiver disponível ou falhar.

✅ Envio de erros críticos para SNS (TOPIC_ARN_ERRORS).

✅ Classificação de risco melhorada (considera tipos sensíveis como CPF, cartão, etc.).

**fluxo do TOOL_LGPD_Check:**

A StepFunction envia o evento.

A Lambda TOOL_LGPD_Check processa:

Usa o Comprehend para detectar PII.

Se falhar, aplica regex fallback.

Resultados são enviados ao TOOL_Corpus.

Erros vão para SQS DLQ e/ou SNS Notificação.

Regex Fallback no TOOL_LGPD_Check.py é um plano B para quando o Amazon Comprehend não estiver disponível (falha de API, região sem suporte a detect_pii_entities, throttling, etc.).

Ele usa expressões regulares (regex) para identificar padrões típicos de dados pessoais (PII) da LGPD, como:

CPF → \b\d{3}\.\d{3}\.\d{3}-\d{2}\b

CNPJ → \b\d{2}\.\d{3}\.\d{3}/\d{4}-\d{2}\b

E-mail → [a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+

Telefone → \b(?:\+55\s?)?(?:\(?\d{2}\)?\s?)?\d{4,5}-\d{4}\b

Ou seja, se o Comprehend não conseguir rodar, o sistema não para: ele ainda tenta detectar CPFs, CNPJs, e-mails e telefones usando regex no texto.

🔎 Isso garante resiliência:

Evita falhas totais em regiões onde o PII detection não funciona bem em português.

Dá uma camada mínima de proteção LGPD, mesmo sem IA.

TOOL_LGPD_Check.py com o Regex Fallback expandido, cobrindo:

✅ CPF

✅ CNPJ

✅ E-mail

✅ Telefone

✅ RG

✅ Cartão de crédito (Visa, Master, Amex, genérico 13–19 dígitos)

✅ Endereço (heurístico: busca por “Rua”, “Av.”, “Alameda”, “Praça”, seguido de número opcional)

Resumo do Fluxo Principal:

Configuração: Inicializa clientes AWS e padrões regex

Validação: Verifica entrada (texto direto ou S3)

Detecção:

Primário: Amazon Comprehend com retry

Fallback: Regex patterns expandidos

Classificação: Avalia risco baseado em tipos críticos e quantidade

Integração:

Armazena resultados no corpus

Notifica Step Functions

Trata erros via DLQ e SNS

Características de Resiliência:

Retry automático com backoff exponencial

Fallback duplo (Comprehend → Regex)

Múltiplos canais de erro (DLQ, SNS, Step Functions)

Logging abrangente para debugging

Alterações feitas

Mantive a estrutura robusta (retry/backoff, S3, QLDB, SNS).

Adicionei a consulta ao Corpus Jurídico Inteligente via Bedrock KB (query_corpus_kb).

Agora cada violação retorna:

tipo de PII

trecho do texto

posição no documento

referências legais e jurisprudenciais (KB)

recomendações LGPD

Logs são enviados ao QLDB para rastreabilidade.

Fallback: se falhar Comprehend → usa Regex; se falhar KB → devolve vazio mas mantém saída consistente.


# TOOL_LGPD_Check.py Exemplo:
exemplo prático de saída JSON do TOOL_LGPD_Checkv1.py atualizado, quando o texto contém um CPF e um e-mail pessoal detectados:

📄 Texto de entrada
O autor João da Silva, CPF 123.456.789-00, enviou petição inicial.  
Contato: joao.silva@email.com

✅ Saída JSON esperada
{
  "status": "SUCCESS",
  "CaseID": "abc-123",
  "TenantID": "TJ-SP",
  "DocumentID": "lgpd_001",
  "TotalViolacoes": 2,
  "Violacoes": [
    {
      "tipo": "CPF",
      "trecho": "123.456.789-00",
      "posicao": [27, 40],
      "referencias_legais": [
        "Artigo 12, LGPD - Dados pessoais sensíveis",
        "STJ - REsp 123456/2022 - Exposição indevida de CPF em autos públicos"
      ],
      "recomendacoes": [
        "Anonimizar ou pseudonimizar CPF antes da publicação.",
        "Garantir base legal para tratamento conforme LGPD."
      ]
    },
    {
      "tipo": "Email",
      "trecho": "joao.silva@email.com",
      "posicao": [67, 88],
      "referencias_legais": [
        "Artigo 46, LGPD - Segurança no tratamento de dados pessoais",
        "TJSP - Apelação Cível nº 100XXXX-45.2021.8.26.0100 - Divulgação de e-mail pessoal sem consentimento"
      ],
      "recomendacoes": [
        "Substituir contato pessoal por e-mail institucional.",
        "Aplicar medidas de segurança para evitar vazamento de dados."
      ]
    }
  ],
  "CorrelationID": "9f3a7b21-1234-4c56-9876-abcdef123456",
  "Timestamp": "2025-09-28T21:10:00Z"
}

📌 Destaques

Cada violação vem com:

Tipo de dado (CPF, Email).

Trecho exato do texto.

Posição no documento (offset).

Referências legais e jurisprudência obtidas do Corpus Jurídico Inteligente (Bedrock KB).

Recomendações práticas de adequação LGPD.

O log completo é registrado no QLDB para auditoria.