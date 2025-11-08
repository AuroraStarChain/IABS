Melhorias implementadas

Entrada enriquecida: lê CaseID, TenantID, UserID, ProcessType, SubType, WorkflowARN, ConfigSource, Version.

Saída padronizada: retorna todos os parâmetros exigidos pelo Event 2STE (CorrelationID, Timestamp, AgentTrace, etc.).

Nova função prepare_rag_query: monta a consulta com base no contexto (ProcessType, SubType, Metadata).

Nova função call_bedrock_rag: preparada para integrar com Amazon Bedrock (Claude/Titan).

Hoje retorna simulação, mas já tem estrutura para uso real.

Auditoria e multitenancy: gera CorrelationID, Timestamp e explica a resposta no campo AgentTrace.

Robustez: retries com backoff exponencial e envio para DLQ em caso de falha.


ajustar o Tool_RAG_Query.py para:

Chamada real ao Bedrock (Claude v3 ou Titan).

Fallback para simulação caso a chamada falhe.

Opção de usar BERTimbau (via SageMaker endpoint) como alternativa, se configurado.

Assim o fluxo fica:

Tenta Claude/Titan no Bedrock.

Se falhar → tenta BERTimbau (SageMaker).

Se tudo falhar → retorna resposta simulada.
