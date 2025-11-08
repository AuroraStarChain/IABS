O que este Lambda faz?

Popula a tabela IABS_Routing → define para onde cada processo (Judicial, Administrativo, Tributário, etc.) deve ser roteado (Lambda alvo).

Popula a tabela IABS_Workflows → mapeia o ARN real da Step Function para cada tenant/processo/subtipo.

Usa datetime.utcnow().isoformat() para versionamento simples (last_updated).

Permite rodar quantas vezes for necessário — put_item sobrescreve se já existir.