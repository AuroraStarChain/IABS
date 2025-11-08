**Observações operacionais (IAM / Infra / Config)**

Permissões Lambda (IAM role) necessárias:

dynamodb:PutItem na tabela IntegracaoIdempotencia (com ConditionExpression) e IntegracaoAudit.

lambda:InvokeFunction para Tool_Glue_Job e (opcional) Tool_Glue_Backup.

sns:Publish para o tópico SNS_TOPIC_ARN (opcional).

DynamoDB schema sugerido:

IntegracaoIdempotencia — PK: request_id (string), atributos: created_at (number), ttl (number).

IntegracaoAudit — PK: request_id, atributos: correlation_id, tenant_id, status, timestamp, details (map).

Step Function deve garantir que o evento inclua sistema e campos básicos; caso contrário, esta Lambda mapeia CaseID/CorrelationID.

Monitoramento: sugerir CloudWatch logs + métricas custom (contadores de OK, ERRO, SKIPPED).

TTL em idempotency table impede crescimento indefinido (ex.: 1 dia, configurável).