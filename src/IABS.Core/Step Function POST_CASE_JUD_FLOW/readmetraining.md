Resumo do que este TOOL faz:

Consome mensagens de feedback publicadas no tópico SNS FEEDBACK_SNS_TOPIC (o evento Lambda recebe o envelope SNS);

Persiste cada feedback em DynamoDB (tabela FEEDBACK_TABLE);

Agrega acurácia por ModelKey / TenantID / Context (janela configurável) e calcula média;

Quando a acurácia média por modelo/contexto cair abaixo do RETRAIN_THRESHOLD (por padrão 0.75), dispara retraining:

se STATE_MACHINE_ARN estiver configurado → inicia execução de Step Functions (recomendado para pipelines controladas);

senão → inicia um SageMaker Training Job simples (fallback);

Atualiza o Model Registry (SageMaker Model Registry) se o retraining for bem-sucedido (opcional, via MODEL_PACKAGE_GROUP_NAME);

Gera relatório resumo em JSON salvo em S3 e notifica stakeholders via SNS / SES;

Registro de auditoria em DynamoDB (tabela AUDIT_TABLE).