**Instruções resumidas antes do código**

Variáveis de ambiente esperadas:

AWS_REGION (ex: sa-east-1)

S3_VERSIONING_BUCKET (bucket onde salvar versões)

DDB_DOC_TABLE, DDB_CASE_TABLE, DDB_AUDIT_TABLE (DynamoDB tables)

IABS_KBUPDATE_SNS_ARN (SNS topic ARN for corpus subscribers)

SM_BERTIMBAU_ENDPOINT (SageMaker endpoint name for BERTimbau) — optional

BEDROCK_KB_ID (optional) and BEDROCK_MODEL_ID (optional) for Bedrock calls

LEDGER_NAME, QLDB_TABLE_NAME (optional) — for QLDB usage

IDEMPOTENCY_TTL_SECONDS (optional) — TTL window for idempotency

Event expected: payload from StepFunction 2STE — must include at minimum CaseID, TenantID, DocumentID, ProcessType, Timestamp (and preferably S3Key, Metadata, CorrelationID, UserID).



**Notas operacionais (deploy / infra)**

IAM role — conceda à Lambda as permissões:

s3:PutObject (prefix the S3 bucket key path)

dynamodb:PutItem, dynamodb:GetItem on DDB_DOC_TABLE, DDB_CASE_TABLE, DDB_AUDIT_TABLE

sns:Publish on IABS_KBUPDATE_SNS_ARN

sagemaker-runtime:InvokeEndpoint for SM_BERTIMBAU_ENDPOINT (if used)

optional: QLDB permissions if writing ledger

SageMaker Endpoint — para produção crie endpoint running BERTimbau (use model artifact or hosted container). Ensure endpoint name matches SM_BERTIMBAU_ENDPOINT.

Tables and Bucket — create DynamoDB tables with pk (partition key) and sk (sort key) and set adequate provisioned capacity or on-demand.

Bedrock — integration is placeholder; implement ingestion API calls per your Bedrock Knowledge Base configuration.

Monitoring — add CloudWatch logs and alarms for Lambda errors and SNS publish failures.

Idempotency — current approach checks doc hash in DynamoDB; if you want strict TTL semantics, add a dedicated idempotency table with TTL attribute.


**arquivo completo TOOL_Corpus_v3.py pronto para uso **(modo simulate por padrão).
Ele implementa:

suporte explícito a todos os campos mínimos definidos em Parâmetros de saída para Event 2STE.txt (CaseID, TenantID, UserID, ProcessType, SubType, PROCESS_TYPE_RULES, DocumentID, S3Key, Metadata, WorkflowARN, ConfigSource, Version, CorrelationID, Timestamp, AgentTrace);

integração com BERTimbau (SageMaker endpoint SM_BERTIMBAU_ENDPOINT ou fallback local via transformers);

publicação de eventos para SNS (IABS_KBUPDATE_SNS_ARN);

gravação em S3 (bucket S3_VERSIONING_BUCKET) com versionamento por timestamp (função store_to_s3_versioned);

persistência idempotente em DynamoDB (tabela CORPUS_INDEX_TABLE) usando CorrelationID ou hash do payload como idempotency key;

função ingest_tool_output(event) que aceita o payload 2STE completo, gera embeddings, persiste e retorna um dict com KnowledgeBaseID, S3Key, DynamoKey e status;

logging e comportamento seguro quando boto3 ou dependências não estão presentes (modo SIMULATE).

**Observações operacionais rápidas**

Idempotência: ingest_tool_output usa CorrelationID quando fornecido; caso contrário gera hash baseado em TenantID/CaseID/DocumentID/Timestamp/WorkflowARN. Dessa forma chamadas repetidas não duplicam registros no DynamoDB (em produção recomenda-se usar ConditionExpression para escrita condicional).

Campos do 2STE.txt: todos os campos listados no arquivo Parâmetros de saída para Event 2STE.txt foram explicitamente considerados e armazenados (CaseID, TenantID, UserID, ProcessType, SubType, PROCESS_TYPE_RULES, DocumentID, S3Key, Metadata, WorkflowARN, ConfigSource, Version, CorrelationID, Timestamp, AgentTrace).

BERTimbau: configure SM_BERTIMBAU_ENDPOINT para executar em produção; caso contrário, o código tentará usar transformers local (instale transformers e torch em dev).

SNS/DynamoDB/S3: configure IABS_KBUPDATE_SNS_ARN, CORPUS_INDEX_TABLE, S3_VERSIONING_BUCKET e as permissões IAM (sagemaker-runtime:InvokeEndpoint, s3:PutObject, sns:Publish, dynamodb:PutItem).

Extensibilidade: o record['bedrock_vector'] está previsto (função embed_with_bedrock stub) caso queira guardar também embeddings de Bedrock; isso facilita RAG híbrido (BERTimbau local + Bedrock embeddings).