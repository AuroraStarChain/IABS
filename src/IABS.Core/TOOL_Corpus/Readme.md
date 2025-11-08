Observações finais e próximos passos sugeridos

IAM: crie/atualize role Lambda com permissões para S3, DynamoDB, SageMaker, Bedrock (se usar), e CloudWatch.

Tabela DynamoDB: defina esquema com PK e índices secundários (GSI) se precisar consultar por DocumentID, TenantID ou CreatedAt.

Bucket S3: habilite políticas de lifecycle e, se usar GZIP_UPLOAD, configurar ContentEncoding correto.

Monitoramento: crie métricas CloudWatch para EmbeddingFailures, SimulatedCount, SageMakerLatency.

Testes: prepare payloads 2STE (judicial/admin/tributário) e execute em ambiente de staging para validar fallbacks.