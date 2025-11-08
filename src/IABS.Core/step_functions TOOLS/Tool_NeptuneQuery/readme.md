Requisitos para o modo online
Para que funcione com o Neptune real, você vai precisar:

Cluster Neptune rodando na sua VPC AWS (porta padrão: 8182).

Security group permitindo acesso da Lambda ao Neptune.

Gremlin-Python instalado na função Lambda.

Variável de ambiente OFFLINE_MODE=false e NEPTUNE_ENDPOINT com o endpoint do cluster.