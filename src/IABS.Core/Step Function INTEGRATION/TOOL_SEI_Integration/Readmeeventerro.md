Explicação dos campos:

RequestId → Identificador único da requisição original (garante rastreabilidade).

DocumentType → Tipo de documento que estava sendo processado.

Status → ERROR indica falha na integração.

ErrorType → Categoria do erro (ex.: ValidationError, ExternalIntegrationError, TimeoutError).

ErrorMessage → Mensagem descritiva do motivo da falha.

Retries → Número de tentativas feitas (inclui backoff).

LastAttempt → Data/hora da última tentativa registrada.

ProtocoloSEI → null pois o SEI não retornou protocolo válido.