Características desta versão

Retries automáticos em caso de erro de acesso (PermissionError) até 3 vezes.

DLQ: eventos persistentes com erro são gravados para análise posterior.

Ingest do resultado na KB antes de retornar ao Step Function.

Logging detalhado no CloudWatch, incluindo tentativas e erros.

Compatível com Step Functions INTEGRACAO, incluindo retry e catch.

