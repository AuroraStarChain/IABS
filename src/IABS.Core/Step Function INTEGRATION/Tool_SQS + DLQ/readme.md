**Observações e próximas etapas**

Permissões IAM obrigatórias:

sqs:SendMessage para DLQ_URL

dynamodb:GetItem e dynamodb:PutItem para IDEMPOTENCY_TABLE e AUDIT_TABLE

logs:* (CloudWatch) — padrão de execução Lambda

DynamoDB schema sugerido:

IntegracaoIdempotencia: PK id (string), atributos: status (S), messageId (S), payloadHash (S), createdAt (N), ttl (N)

IntegracaoAudit: PK request_id (string) ou request_id + timestamp

SQS DLQ deve ser uma FIFO queue com ContentBasedDeduplication desabilitado (usamos MessageDeduplicationId).

Testes: execute em ambiente local com LOCAL_SIMULATE=true e verifique /tmp arquivos de idempotência simulada.

Monitoramento: adicionar métricas CloudWatch (contadores sent, idempotent, error) via Embedded Metrics (opcional).