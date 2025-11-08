**Observações operacionais e próximos passos sugeridos**

Permissões IAM (mínimo):

dynamodb:GetItem em RULES_TABLE

dynamodb:PutItem em OUTPUT_TABLE e AUDIT_TABLE

s3:PutObject no bucket OUTPUT_S3_BUCKET (se usado)

Schema DynamoDB RULES_TABLE: PK=TenantID, SK=ProcessType com atributo Rules (lista de objetos rule).

Regras: manter Type simples: regex e condition. A condition usa safe_eval (AST-limited) que permite funções em SAFE_GLOBALS.

Testes: crie fixtures com exemplos judiciais/administrativos/tributários e valide extrações, limites e timeouts.

Observability: adicionar métricas CloudWatch (ExtractedCount, RulesApplied, ExecutionTime).

Harden: revisar ALLOWED_AST_NODES e SAFE_GLOBALS conforme riscos e necessidades.