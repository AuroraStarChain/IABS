✅ Fluxo de Execução

Documento cai no Intake Agent.

AI Analysis Agent v6 processa e publica evento DocumentAnalyzed no EventBridge.

Regra do EventBridge direciona evento ao REACT Agent.

REACT Agent consulta TenantID/CaseID/AISummary → dispara workflow (Step Functions).