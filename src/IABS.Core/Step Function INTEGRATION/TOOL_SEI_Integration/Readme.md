este Local com SAM

No terminal, rode:

sam build
sam local invoke ToolSEIIntegrationFunction --event event.json


Se o RequestId já existir na DynamoDB (tabela SEIIntegrationRequests), a Lambda deve retornar que já foi processado (idempotência).
Se falhar a chamada ao SEI, deve tentar novamente com retry + backoff exponencial.