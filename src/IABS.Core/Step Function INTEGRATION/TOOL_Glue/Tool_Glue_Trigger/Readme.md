Funcionalidades incluídas:

_validate_event_fields(event) — valida e normaliza o evento segundo Parâmetros de saída para Event 2STE.txt.

_build_glue_args(normalized) — constrói argumentos --KEY passados ao Glue Job (mapeamento consistente).

_audit_log(normalized, job_run_id, status, message) — grava um registro de auditoria em DynamoDB (GLUE_AUDIT_TABLE) ou imprime em modo local.

_handle_client_error(exc) — transforma erros botocore/ClientError em mensagens amigáveis.

lambda_handler(event, context) — orquestra validação, disparo do Glue Job, grava audit e resposta estruturada.

LOCAL_SIMULATE=true para testes locais (não chama AWS, faz simulações e imprime resultado).

Exemplos funcionais — visão executiva (apenas nomes de campos de entrada/saída + resumo)
1) Contexto Judicial

Entrada (principais campos):

CaseID, TenantID, ProcessType (Judicial), SubType (Sentença), DocumentID, S3Key (SOURCE_S3_PATH), DEST_S3_PATH, CorrelationID, Timestamp.

Saída (principais campos):

status: OK

JobName: SIAFI_ETL_JOB

JobRunId: jr-xxxx

arguments: (mapa --SOURCE_S3_PATH, --DEST_S3_PATH, --TENANT_ID, --CORRELATION_ID, ...)

Resumo funcional:

Dispara job ETL para processar sentenças do S3, converte para formato processado (parquet), grava no destino e registra audit com CaseID/TenantID/JobRunId.

2) Contexto Administrativo

Entrada (principais campos):

CaseID, TenantID, ProcessType (Administrativo), SubType (Relatório Financeiro), S3Key, DEST_S3_PATH, CorrelationID.

Saída:

status: OK

JobName, JobRunId, arguments

Resumo funcional:

Consolida relatórios administrativos via Glue, atualiza catálogo e grava auditoria com metadados (tenant/process_type).

3) Contexto Tributário

Entrada:

CaseID, TenantID, ProcessType (Tributário), SubType (Auto de Infração), S3Key, DEST_S3_PATH, CorrelationID.

Saída (em caso de erro de Glue):

status: ERRO

error: { code: "ConcurrentRunsExceededException", message: "..." }

message: texto amigável para Step Function

Resumo funcional:

Dispara job ETL; se Glue retornar erro (ex.: limite de execuções concorrentes), erro é capturado, audit é gravado (status=ERROR) e resposta estruturada é retornada para o Step Function para Catch/Retry/Compensate.

Observações operacionais rápidas

IAM: a Lambda precisa de glue:StartJobRun e dynamodb:PutItem (se GLUE_AUDIT_TABLE configurada).

Glue Job: parametrizar para aceitar os argumentos usados (--SOURCE_S3_PATH, --DEST_S3_PATH, --METADATA, --TENANT_ID, --CORRELATION_ID, etc.).

Step Functions: use o retorno status / error para modelar Choice/Catch/Retry.

Local testing: defina LOCAL_SIMULATE=true e executável com python Tool_Glue_Trigger_v2.py.