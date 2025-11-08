import boto3
import json
import base64

# Cliente do Amazon Textract
textract = boto3.client('textract')

def lambda_handler(event, context):
    """
    Tool_OCR: Recebe um documento (PDF ou imagem base64) e retorna o texto extraído.
    
    Entrada esperada (event):
    {
        "document_base64": "<base64_string_do_arquivo>"
    }

    Saída:
    {
        "text": "Texto extraído completo",
        "blocks": [ ... ]  # Blocos completos de Textract (opcional)
    }
    """


# Restante do seu código...
    # Decodifica o documento base64
    try:
        file_bytes = base64.b64decode(event['document_base64'])
    except Exception as e:
        return {
            "statusCode": 400,
            "error": f"Erro ao decodificar base64: {str(e)}"
        }

    try:
        # Chamada ao Amazon Textract para extração de texto
        response = textract.analyze_document(
            Document={'Bytes': file_bytes},
            FeatureTypes=["TABLES", "FORMS"]
        )

        # Extrai o texto bruto
        extracted_text = ""
        for block in response['Blocks']:
            if block['BlockType'] == 'LINE':
                extracted_text += block['Text'] + "\n"

        return {
            "statusCode": 200,
            "text": extracted_text.strip(),
            "blocks": response['Blocks']  # Inclui todos os dados, opcional
        }

    except Exception as e:
        return {
            "statusCode": 500,
            "error": f"Erro Textract: {str(e)}"
        }