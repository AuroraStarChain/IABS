Fluxo da Função

Recebe o evento com TenantID, escopo (Federacao, Estadual, Municipal), categoria (HITL, Infra, etc.), horas, custo-hora, custos extras.

Calcula o custo total.

Armazena em DynamoDB → consulta rápida e relatórios.

Replica em QLDB → auditoria imutável dos custos.

Retorna resposta JSON com status.

**TOOL_CostAggregator_v2.py** completo, pronto para implantação em AWS Lambda (Python 3.9+).
O código:

aceita payload 2STE (wrapper _sanitize_event_2ste / lambda_handler_extended);

agrega custos por Category, ProcessType e Scope;

grava resultados no DynamoDB e tenta registrar no QLDB (com fallback seguro para DynamoDB se QLDB indisponível);

registra audit trail em tabela separada (AUDIT_TABLE);

produz AdjustedCost aplicando regras simples por ProcessType (extensível via PROCESS_TYPE_RULES);

inclui modo resiliente (continua e marca Simulated se houver falhas em infra);

comentários linha-a-linha em português explicando cada passo.

Atenção operacional (env / IAM):

Defina variáveis de ambiente na Lambda: COSTS_DDB_TABLE, AUDIT_TABLE, QLDB_LEDGER_NAME (opcional), QLDB_TABLE (opcional), DEFAULT_SCOPE (ex: "Federal"), LOG_LEVEL.

Permissões IAM mínimas: dynamodb:PutItem, dynamodb:UpdateItem, dynamodb:GetItem, qldb:SendCommand (se usar QLDB), cloudwatch:PutMetricData, logs:*.

QLDB: este código faz tentativa de gravação usando qldb control-plane only as a simplified safe attempt; para integrações robustas com QLDB use o AWS QLDB Driver (amazon-qldb-driver) em layer ou implementações mais completas.

