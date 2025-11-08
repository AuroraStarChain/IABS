
#Pré-requisitos:
#Bucket S3 com os documentos digitalizados (formato PDF ou imagem).

#Permissões IAM para Textract (textract:*) e S3 (s3:GetObject, s3:ListBucket).

#AWS SDK boto3.
 #   Evento esperado:
  #  {
  #      "bucket": "nome-do-bucket",
   #     "document_key": "caminho/do/arquivo.pdf"
   # }
  #  """


def lambda_handler(event, context):
    try:
        
        record = event['Records'][0]
        bucket = record['s3']['bucket']['name']
        document_key = record['s3']['object']['key']

        response = textract.start_document_text_detection(
            DocumentLocation={'S3Object': {'Bucket': bucket, 'Name': document_key}}
        )

        job_id = response['JobId']
        print(f"OCR iniciado para {document_key} - Job ID: {job_id}")

        return {'statusCode': 200, 'body': f'OCR iniciado com Job ID: {job_id}'}

    except Exception as e:
        print(f"Erro: {e}")
        return {'statusCode': 500, 'body': str(e)}
