aarquivo TOOL_OCR_serverless_refatorado.py com a refatoração completa e comentários linha-a-linha, aplicando todas as sugestões (sem PIL/cache local, PDFs assíncronos, retries via botocore, marcação MOCK, multi-tenant, handlers submit_handler e callback_handler).

Quer que eu também gere:

um template SAM mínimo ligando esses handlers a API Gateway + SNS do Textract + DynamoDB/S3, ou

um exemplo de evento SNS e um payload de teste para você disparar localmente?

Você disse:
sim
O ChatGPT disse:

Perfeito 🚀 Vou te entregar os dois artefatos:

Template SAM mínimo que cria:

API Gateway REST com dois endpoints (/ocr/submit e /ocr/callback)

Duas Lambdas (TOOL_OCR_submit_handler e TOOL_OCR_callback_handler)

DynamoDB para persistência (IABS_OCR_Metadata)

Bucket S3 para armazenar os documentos e resultados (iabs-ocr-bucket)

SNS configurado para receber eventos de job do Textract e disparar para a Lambda de callback

Eventos de teste para você simular localmente no sam local invoke.

📌 Template SAM (template.yaml)
AWSTemplateFormatVersion: '2010-09-09'
Transform: AWS::Serverless-2016-10-31
Description: >
  Projeto IABS/OCR - Serverless Multitenant SaaS
  OCR + Estruturação Jurídica com Textract, LLM, BERTimbau, Bedrock

Globals:
  Function:
    Timeout: 900
    MemorySize: 512
    Runtime: python3.12
    Handler: app.lambda_handler
    Architectures:
      - x86_64

Resources:

  OCRBucket:
    Type: AWS::S3::Bucket
    Properties:
      BucketName: !Sub "iabs-ocr-bucket-${AWS::AccountId}"

  OCRMetadataTable:
    Type: AWS::DynamoDB::Table
    Properties:
      TableName: IABS_OCR_Metadata
      BillingMode: PAY_PER_REQUEST
      AttributeDefinitions:
        - AttributeName: DocumentId
          AttributeType: S
      KeySchema:
        - AttributeName: DocumentId
          KeyType: HASH

  OCRSubmitFunction:
    Type: AWS::Serverless::Function
    Properties:
      FunctionName: TOOL_OCR_submit_handler
      CodeUri: ./src/
      Handler: TOOL_OCR_serverless_refatorado.submit_handler
      Policies:
        - S3FullAccessPolicy:
            BucketName: !Ref OCRBucket
        - DynamoDBCrudPolicy:
            TableName: !Ref OCRMetadataTable
        - Statement:
            - Effect: Allow
              Action:
                - textract:StartDocumentTextDetection
                - textract:StartDocumentAnalysis
              Resource: "*"
      Events:
        ApiEvent:
          Type: Api
          Properties:
            Path: /ocr/submit
            Method: post

  OCRCallbackFunction:
    Type: AWS::Serverless::Function
    Properties:
      FunctionName: TOOL_OCR_callback_handler
      CodeUri: ./src/
      Handler: TOOL_OCR_serverless_refatorado.callback_handler
      Policies:
        - S3FullAccessPolicy:
            BucketName: !Ref OCRBucket
        - DynamoDBCrudPolicy:
            TableName: !Ref OCRMetadataTable
        - Statement:
            - Effect: Allow
              Action:
                - textract:GetDocumentAnalysis
                - textract:GetDocumentTextDetection
              Resource: "*"
      Events:
        SNSEvent:
          Type: SNS
          Properties:
            Topic: !Ref OCRTextractSNSTopic

  OCRTextractSNSTopic:
    Type: AWS::SNS::Topic
    Properties:
      TopicName: IABS_Textract_Notifications

Outputs:
  ApiUrl:
    Value: !Sub "https://${ServerlessRestApi}.execute-api.${AWS::Region}.amazonaws.com/Prod"
  OCRBucketName:
    Value: !Ref OCRBucket
  OCRMetadataTable:
    Value: !Ref OCRMetadataTable
  OCRSNSTopic:
    Value: !Ref OCRTextractSNSTopic

📌 Evento de teste para Submit Lambda (submit_event.json)
{
  "tenant_id": "TJSP",
  "case_id": "12345-67.2025.8.26.0100",
  "s3_bucket": "iabs-ocr-bucket-123456789012",
  "s3_key": "documentos/peticao_inicial.pdf",
  "doc_type": "peticao"
}

📌 Evento SNS de Callback (callback_event.json)
{
  "Records": [
    {
      "Sns": {
        "Message": "{\"JobId\":\"abcd1234-5678-90ef-ghij-klmnopqrstuv\",\"Status\":\"SUCCEEDED\",\"DocumentLocation\":{\"S3ObjectName\":\"documentos/peticao_inicial.pdf\",\"S3Bucket\":\"iabs-ocr-bucket-123456789012\"}}"
      }
    }
  ]
}


👉 Com isso, você pode:

Subir o projeto com sam deploy --guided

Testar localmente com:

sam local invoke OCRSubmitFunction -e submit_event.json
sam local invoke OCRCallbackFunction -e callback_event.json
