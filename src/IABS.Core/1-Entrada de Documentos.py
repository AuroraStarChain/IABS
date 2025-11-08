#Ação: Recebimento de documentos judiciais ou administrativos via upload, e-mail ou integração com portais.
#Serviços AWS:
#Amazon S3 (armazenamento dos arquivos)
#Amazon S3 Event Notification → Lambda
#Python
# Lambda acionado por evento S3 para início do processamento
def lambda_handler(event, context):
    document_key = event['Records'][0]['s3']['object']['key']
process_document(document_key)