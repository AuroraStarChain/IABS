**Parâmetros de saída para Event 2STEP de chamada para StepFunction
Identificação do contexto**

CaseID → ID único do caso (UUID ou chave de negócio).
TenantID → Identificador do tenant (ex: TJ-SP).
UserID (opcional) → Identificação do usuário ou sistema que iniciou o caso.
**Informações do processo**
ProcessType → Tipo do processo (Judicial, Administrativo, Tributário etc.).
SubType → Subtipo do processo (Petição Inicial, Sentença, Recurso, etc.).
PROCESS_TYPE_RULES → Regras derivadas do Knowledge Base (Claude/Titan embeddings).
**Documento / Entrada de análise**
DocumentID → ID do documento dentro do caso.
S3Key → Caminho no S3 onde o documento original está armazenado.
Metadata → Metadados enriquecidos (GPS, data, hash do arquivo, OCR aplicado etc.).
**Workflow selecionado**
WorkflowARN → ARN da Step Function escolhida pelo TOOL_EscolherASLNegocio.
ConfigSource → Origem da configuração (Tenant ou Global).
Version → Versão do workflow utilizada.
**Auditoria / rastreabilidade**
CorrelationID → ID único de correlação de evento (para rastrear em logs).
Timestamp → Momento de decisão/orquestração.
AgentTrace → Resumo da interação do agente ReAct (explicação de por que escolheu aquele workflow)