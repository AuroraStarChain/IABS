Estrutura recomendada da tabela DynamoDB (CostRecords)

Chaves primárias para garantir multi-tenant isolation:

Partition Key (PK): TenantID

Sort Key (SK): RecordID

Isso garante que os custos de cada tribunal/tenant fiquem isolados.