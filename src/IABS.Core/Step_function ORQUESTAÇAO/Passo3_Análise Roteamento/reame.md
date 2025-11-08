Função decide_and_route_action.py

Essa função implementa o “cérebro jurídico”:

Recebe texto processado.

Chama BERTimbau (SageMaker endpoint).

Adjudica TipoDocumento.

Persiste no Bedrock Knowledge Base com metadados.