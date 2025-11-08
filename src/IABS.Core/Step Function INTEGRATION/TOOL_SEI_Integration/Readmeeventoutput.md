Explicação dos campos:

RequestId → Identificador único do pedido, recebido como entrada (garante idempotência).

DocumentType → Tipo de documento processado (mapeado para headers/metadata do SEI).

Status → Resultado final da integração (SUCCESS ou FAILED).

ProtocoloSEI → Número de protocolo/ID retornado pelo sistema SEI após o registro.

Mensagem → Texto descritivo do resultado da operação.

Metadata → Informações adicionais para rastreabilidade:

DataEnvio → Timestamp UTC do envio.

UsuarioResponsavel → Lambda ou usuário que fez a integração.

Tentativas → Número de tentativas feitas (usado em retry/backoff).

HeadersUtilizados → Headers dinâmicos aplicados conforme DocumentType.



