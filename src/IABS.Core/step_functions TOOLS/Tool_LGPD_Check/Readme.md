Como testar localmente
bash

Editar
# Build
sam build

# Invoke local
sam local invoke ToolLGPDCheckFunction --event event.json
Como fazer deploy
bash

Editar
sam deploy --guided

 Estrutura da Entrada:
json
{  "text": "O CPF do autor é 123.456.789-00 e o email é jose@exemplo.com"}
Estrutura da Saída:
json
{  "statusCode": 200,
  "violations": [
    {"Type": "NAME", "Score": 0.98},
    {"Type": "EMAIL", "Score": 0.95},
    {"Type": "CPF", "Score": 0.97}
  ],
  "violation_detected": true}
  

  Tipos de PII detectáveis (segundo Amazon Comprehend):
NAME, ADDRESS, EMAIL, CPF, PHONE, BANK_ACCOUNT, GOVERNMENT_ID, etc.
Melhorias Futuras:
Aumentar a base com entidades personalizadas usando Comprehend Custom Entity Recognizer;
Aplicar regras específicas do setor público (Ex: documentos judiciais, pareceres);
Validar campos críticos com regex (como CPF, RG, CNH);
Persistir violações em Amazon DynamoDB ou gerar alarmes com SNS.

incluida no final chamada de ingestion no KB
ingest_tool_output(
    tool_name="TOOL_LGPD_Check",
    document_id="lgpd_001",
    text="Identificação de PII em contrato de prestação de serviços...",
    metadata={"tipo": "LGPD", "risco": "alto"}
)

Notas operacionais e recomendações (importante)

Comprehend PII: verifique disponibilidade do recurso detect_pii_entities para pt na região escolhida. Em algumas regiões/modelos pode ser necessário usar detect_entities ou treinar detector customizado. Ajuste language conforme necessário.

Permissões IAM: a role da Lambda precisa de permissões:

comprehend:DetectPiiEntities

lambda:InvokeFunction (para invocar TOOL_Corpus)

sqs:SendMessage (para DLQ)

states:SendTaskSuccess / states:SendTaskFailure (se usar Step Functions taskToken)

sns:Publish (opcional)
Garanta princípio do menor privilégio (especificar ARNs ao invés de "*").

TOOL_Corpus Lambda: defina TOOL_CORPUS_LAMBDA_NAME no ambiente Lambda (nome exato ou ARN). A TOOL_Corpus deve aceitar o payload no formato {"action":"ingest",...} conforme implementado antes.

DLQ: configure a fila SQS DLQ e defina DLQ_SQS_URL. Mensagens enviadas contêm payload do evento + contexto do erro (útil para investigação).

Step Functions: se seu Step Function usar integração direta com lambda (RequestResponse) sem taskToken, o retorno da lambda será usado; caso use callback pattern, então ela deverá receber taskToken e usar send_task_success/send_task_failure — o código suporta ambos.

Observabilidade: considere instrumentar métricas CloudWatch (contadores de findings, latência, erros) e criar alarmes para filas DLQ e taxa de erros.

Segurança: se os textos contêm PII sensível, evite logar os textos inteiros em produção; use redact/partial snippets nos logs. Aqui há logs de exemplo; em produção restrinja ou anonimize.

Exemplo de Evento de Entrada (JSON)
{
  "document_id": "lgpd_001",
  "text": "Identificação de PII em contrato de prestação de serviços...",
  "metadata": {
    "tipo": "LGPD",
    "risco": "alto"
  }
}

🔹 Exemplo de Saída
{
  "tool": "TOOL_LGPD_Check",
  "document_id": "lgpd_001",
  "violations": [
    {
      "Type": "NAME",
      "Score": 0.99,
      "BeginOffset": 12,
      "EndOffset": 26
    }
  ],
  "metadata": {
    "tipo": "LGPD",
    "risco": "alto"
  },
  "status": "SUCCESS"
}


👉 Essa Lambda já está preparada para ser chamada pela Step Function TOOLS, e em caso de erro (falha Comprehend, timeout etc.), o evento é automaticamente persistido na DLQ (SQS) para auditoria e retry manual.