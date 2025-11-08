Explicação

Evento recebido → Vem no formato JSON que você definiu (RecordID, TenantID, Hours etc.).

Validação e conversão → Garante que valores como Hours, HourlyRate e TotalCost sejam floats.

QLDB Session API → Abre sessão, inicia transação, executa INSERT INTO CostAudit ?, e faz commit.

Persistência → Cada registro é imutável no QLDB (auditável e rastreável).

Independente → Esse Lambda pode ser acionado por EventBridge, SNS, API Gateway ou Step Functions.