Step Function ORQUESTAÇÃO

A Step Function define a sequência:

iabs_textract_starter → Executa OCR com Tesseract + Textract.

    Gera JSON estruturado (plain_text, tables, forms).

    Propaga metadados GPS (Tenant, Case, Document).

iabs_Comprehend → Identifica entidades básicas (datas, nomes, valores).

    Pode usar Amazon Comprehend ou Bedrock Foundation Model.

iabs_ai_analysis_agent.py (decide_and_route_action.py) →

    Chama BERTimbau (SageMaker) para classificação NER jurídico.

    Decide tipo do documento (ata, contrato, edital, sentença etc.).

    Retorna estrutura padronizada e metadados.

    Persiste no Bedrock Knowledge Base e no DynamoDB.