**versão completa e pronta para produção do TOOL_OCR adaptado para processamento em lote/legado (TOOL_OCR_BATCH).**
Entreguei um único módulo Python (tool_ocr_batch.py) pensado para rodar como Lambda (empacotado como função ou container), integrando:

chamada assíncrona ao Amazon Textract para PDFs (start_document_text_detection / start_document_analysis)

chamada síncrona detect_document_text para imagens (PNG/JPG/TIFF) quando fizer sentido

persistência de metadados em DynamoDB (idempotência + flags)

gravação do texto extraído em S3 (TEXT_BUCKET) para auditoria/consumo posterior

marcação Mock em DynamoDB em caso de falhas com motivo (para UI exibir aviso)

configuração por variáveis de ambiente (Tabela DDB, buckets, índices etc.)

compatibilidade para integração com Step Functions, SQS e SNS (Textract SNS notifications)

tratamento robusto de erros, retries (botocore Config), logs estruturados e métricas básicas

Observação: o módulo assume que há uma Lambda separada (callback) ou SNS configurada para receber as notificações do Textract e chamar process_completed_job (método no mesmo módulo) — incluí essa função pronta para ser usada como handler de callback também.

Como usar (resumo rápido)

Deploy no Lambda (ou container) com as variáveis de ambiente definidas (ver seção ENV VARS no topo do arquivo).

Para processar documentos legados em lote: dispare este handler em um Step Functions Map/MapState ou em uma função que itere objetos S3 (ou use S3 Inventory + SQS).

Configure Textract para notificar um SNS Topic e associe o tópico à Lambda callback_handler que chama process_completed_job(event, context)

**Notas de PRODUÇÃO (importantes — leia antes de deploy)**

IAM (least privilege)

Lambda start function needs:

textract:StartDocumentTextDetection, textract:StartDocumentAnalysis

s3:GetObject on source bucket

dynamodb:PutItem on metadata table

Lambda callback function needs:

textract:GetDocumentTextDetection, textract:GetDocumentAnalysis

s3:PutObject on TEXT_BUCKET

dynamodb:UpdateItem, dynamodb:Query (and Query on GSI if used)

Avoid * resources; scope ARNs to the exact resources.

Textract SNS setup

Create SNS topic that Textract can publish to (requires a role for Textract with permission to publish).

Subscribe the callback Lambda to that SNS topic in your SAM/CDK.

DynamoDB GSI for JobId

Create a GSI on the metadata table with partition key TextractJobId to avoid expensive scans when correlating job -> doc. Name it same as DDB_TEXTRACTJOBID_INDEX.

Step Functions / Batch Orchestration

For legacy processing use an S3 Inventory or ListObjects -> feed SQS -> Lambda start in a Map/parallelized Step Function.

Respect Textract TPS quotas; use SQS throttling and Lambda reserved concurrency to limit rate.

Monitoring & Alerts

CloudWatch Alarms on: Mock rate (items marked mock), Lambda errors, SQS DLQ size, Textract throttling errors.

Use CloudWatch Metrics or custom metric (e.g., IABS/OCR/MockRate).

Data protection / LGPD

S3 objects must be encrypted (SSE-KMS recommended).

Dynamically redact PII if required before indexing into Bedrock/OpenSearch.

Retries & Dead-letter

Use DLQ (SQS) for failed processing paths; implement re-processing pipeline to re-run failed jobs after fixing root cause.

Block storage caution

Do not store full Blocks in DynamoDB for very large documents; instead store S3 pointer to JSON file and keep blocks in S3 if needed.

Cost control

Textract and Bedrock/SageMaker are cost-sensitive. For huge legacy loads, consider bulk pricing/executions planning.