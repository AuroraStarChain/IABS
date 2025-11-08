import boto3
import os
import json
import logging

# Configuração do logger
logger = logging.getLogger()
logger.setLevel(logging.INFO)

def classify_text(text):
    """
    Classifica o texto usando Amazon Comprehend Custom Classification.
    Retorna a lista de classes com score de confiança.
    """
    comprehend = boto3.client('comprehend')
    endpoint_arn = os.environ.get("COMPREHEND_CUSTOM_ENDPOINT_ARN")

    if not endpoint_arn:
        raise ValueError("A variável COMPREHEND_CUSTOM_ENDPOINT_ARN não está definida.")

    try:
        response = comprehend.classify_document(
            Text=text,
            EndpointArn=endpoint_arn
        )
        classes = response.get('Classes', [])
        return sorted(classes, key=lambda x: x['Score'], reverse=True)
    except Exception as e:
        logger.error(f"Erro ao classificar texto com Amazon Comprehend: {str(e)}")
        raise

def lambda_handler(event, context):
    """
    Lambda Tool_Classifier: Recebe um texto e retorna a classe e confiança
    usando Amazon Comprehend Custom Classification.
    """
    logger.info(f"Evento recebido: {json.dumps(event)}")

    try:
        # Extração do texto
        if 'text' in event:
            texto_entrada = event['text']
        elif 'body' in event:
            body = json.loads(event['body']) if isinstance(event['body'], str) else event['body']
            texto_entrada = body.get('text', '')
        else:
            raise ValueError("Texto de entrada não encontrado no evento.")

        if not texto_entrada:
            raise ValueError("Texto de entrada está vazio.")

        # Classificação
        resultado = classify_text(texto_entrada)

        if not resultado:
            return {
                'statusCode': 200,
                'body': json.dumps({'message': 'Nenhuma classe detectada.'})
            }

        top_class = resultado[0]['Name']
        confidence = round(resultado[0]['Score'], 4)

        logger.info(f"Classe detectada: {top_class} (Confiança: {confidence})")

        return {
            'statusCode': 200,
            'body': json.dumps({
                'class': top_class,
                'confidence': confidence,
                'full_result': resultado
            })
        }

    except Exception as e:
        logger.error(f"Erro na execução da Lambda Tool_Classifier: {str(e)}")
        return {
            'statusCode': 500,
            'body': json.dumps({'error': str(e)})
        }
  