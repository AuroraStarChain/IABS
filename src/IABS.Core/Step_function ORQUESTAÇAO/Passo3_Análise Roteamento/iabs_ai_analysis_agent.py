import boto3
import json
import os
import base64

# Configuração do cliente Bedrock Runtime
bedrock_runtime = boto3.client('bedrock-runtime', region_name='us-east-1')
# Configuração do SageMaker Runtime
sagemaker_runtime = boto3.client('sagemaker-runtime')

# Nome do endpoint SageMaker com o modelo BERTimbau
BERTIMBAU_ENDPOINT = os.environ.get('BERTIMBAU_ENDPOINT', 'bertimbau-endpoint')

def consulta_agente_claude3(prompt):
    response = bedrock_runtime.invoke_model(
        modelId='anthropic.claude-3-sonnet-20240229-v1:0',
        body=json.dumps({
            "messages": [
                {"role": "user", "content": prompt}
            ],
            "max_tokens": 1024,
            "temperature": 0.2
        }),
        accept='application/json',
        contentType='application/json'
    )
    result = json.loads(response['body'].read())
    resposta = result['content'][0]['text']
    return resposta

def AnaliseBERTimbau(texto):
    response = sagemaker_runtime.invoke_endpoint(
        EndpointName=BERTIMBAU_ENDPOINT,
        ContentType='application/json',
        Body=json.dumps({'inputs': texto})
    )
    result = response['Body'].read().decode('utf-8')
    return json.loads(result)

def decide_and_route_action(event, context):
    try:
        documento_base64 = event.get('documento_base64')
        if not documento_base64:
            raise ValueError("Campo 'documento_base64' é obrigatório.")

        # Decodifica o texto base64 do documento
        documento_texto = base64.b64decode(documento_base64).decode('utf-8')

        # Prompt para Claude 3 decidir qual rota seguir
        prompt = f"""
        Você é um agente inteligente jurídico.
        Analise o seguinte conteúdo extraído de OCR:

        \"\"\"{documento_texto}\"\"\"

        Responda apenas com uma das opções:
        - usar_bertimbau
        - classificar_diretamente
        """

        resposta_agente = consulta_agente_claude3(prompt).strip().lower()

        if "usar_bertimbau" in resposta_agente:
            resultado = AnaliseBERTimbau(documento_texto)
            return {
                "statusCode": 200,
                "rota": "bertimbau",
                "resultado_bertimbau": resultado
            }
        elif "classificar_diretamente" in resposta_agente:
            return {
                "statusCode": 200,
                "rota": "classificar_diretamente",
                "mensagem": "O agente Claude decidiu seguir com classificação direta."
            }
        else:
            return {
                "statusCode": 400,
                "rota": "indefinida",
                "mensagem": f"Resposta inesperada do agente Claude: {resposta_agente}"
            }

    except Exception as e:
        return {
            "statusCode": 500,
            "error": str(e)
        }       
