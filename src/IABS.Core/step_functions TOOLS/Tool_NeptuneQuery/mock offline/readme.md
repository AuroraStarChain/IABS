
Como funciona o mock offline?
A cada invocação, a Lambda mantém um dicionário global (simulando banco) com vértices e arestas.

Operações de criação adicionam vértices/arestas ao dicionário.

Consultas Gremlin simples são simuladas para retornar dados desse dicionário.

Obviamente não é persistente entre execuções, mas serve para testar a lógica de criação/consulta.