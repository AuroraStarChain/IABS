Explicação dos campos:

RequestId → UUID único para garantir idempotência (armazenado no DynamoDB).

DocumentType → Tipo do documento (ex.: PeticaoInicial, Sentenca, RecursoApelacao, EmbargosDeclaracao, ExecucaoFiscal, AuditoriaBancaria, PublicacaoPortaria).

Body → Conteúdo específico do documento, incluindo metadados e anexos (se houver).

Metadata → Informações adicionais de rastreabilidade (origem do evento, data/hora UTC).

👉 Esse JSON será usado pela Lambda Tool_SEI_Integration para:

Verificar se o RequestId já foi processado (idempotência com DynamoDB).

Selecionar os headers/metadata corretos conforme o DocumentType.

Enviar a requisição ao sistema externo SEI.

Retornar sucesso ou falha para a Step Function INTEGRAÇÃO (com retry/backoff em caso de erro).



