orkflow Step Functions (ASL JSON) chamado TOOLS já pronto para colar no AWS Console › Step Functions › Create state machine › Write your workflow in code.
Ele:

começa com OCR do arquivo do S3

classifica o documento

decide dinamicamente o ramo com Choice conforme $.tipo_documento

inclui checagem LGPD com desvio para intervenção humana (via SNS Publish) quando necessário

usa as suas Lambdas TOOL_*.py: Tool_OCR, Tool_Classifier, Tool_LGPD_Check, Tool_RAG_Query, tool_rag_query_fake, tool_neptune_query, tool_signature, Tool_Signature_Validator

adiciona Retries, Catch e um Sumário final

mantém um contrato de entrada/saída consistente entre etapas (ver tabela logo abaixo)

Substitua REGION e ACCOUNT_ID pelos seus valores. Substitua o ARN do tópico SNS em NotifyHumanReview.TopicArn.
Veja a tabela de contratos de entrada/saída entre etapas:   

Como funciona o mock offline?   
A cada invocação, a Lambda mantém um dicionário global (simulando banco) com vértices e arestas.
Operações de criação adicionam vértices/arestas ao dicionário.
Consultas Gremlin simples são simuladas para retornar dados desse dicionário.
Obviamente não é persistente entre execuções, mas serve para testar a lógica de criação/consulta.
O TOOLS é um fluxo de trabalho Step Functions (ASL JSON) que integra várias ferramentas para processar documentos. Ele inclui:
# TOOLS Step Functions Workflow
O TOOLS é um fluxo de trabalho Step Functions (ASL JSON) que integra várias ferramentas para processar documentos. Ele inclui:

State Machine TOOLS estendido no formato JSON pronto para upload no AWS Step Functions Console, cobrindo os 7 casos que você listou:

Petição Inicial

Sentença

Recurso de Apelação

Embargos de Declaração

Execução Fiscal

Auditoria de extrato bancário (Financeiro)

Publicação de Portaria (Administrativo)

O fluxo vai funcionar assim:

Recebe entrada com tipo_documento.

Escolhe o ramo do workflow com um Choice State.

Executa lambdas específicas para cada tipo.

Inclui tratamento de erros, paralelismo quando faz sentido, e pontos de intervenção humana (Pause Manual).

