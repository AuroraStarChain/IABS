Detalhes:

RequestId → identificador único da requisição (usado na idempotência com DynamoDB).

DocumentType → chave que define qual mapeamento de headers/metadata será usado para integração com o SEI.

Exemplo: "PeticaoInicial", "Sentenca", "ExecucaoFiscal", "AuditoriaFinanceira".

Body → payload do documento judicial/administrativo:

ProcessNumber → número único do processo.

Parties → partes envolvidas com papéis diferentes.

Content → corpo textual do documento.

Attachments → anexos armazenados no S3, prontos para serem enviados ao SEI.

👉 Esse JSON é exatamente o que o Step Function INTEGRAÇÃO vai passar para a Lambda Tool_SEI_Integration