

import json  # Importa o módulo para trabalhar com JSON
import boto3  # Biblioteca da AWS para interagir com seus serviços
import os  # Usado para acessar variáveis de ambiente
import logging  # Para registrar logs da execução
from botocore.exceptions import ClientError  # Captura exceções específicas da AWS
import base64


# Configuração básica do logger
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Nome do agente no Bedrock, armazenado como variável de ambiente
AGENT_ID = os.environ.get("AGENT_ID")

# Sessão e cliente da AWS Bedrock
bedrock_runtime = boto3.client('bedrock-agent-runtime')

# Função principal invocada pela Lambda
def lambda_handler(event, context):
    """
    Esta função é invocada a partir da Step Function.
    Recebe o conteúdo extraído do OCR e metadados, e solicita uma ação de um agente de IA.
    """
    logger.info("Evento recebido: %s", json.dumps(event))

    # Extrai os dados do evento
    ocr_text = event.get("ocrText", "")
    gps_location = event.get("gpsLocation", "")
    document_metadata = event.get("metadata", {})

    # Construção da mensagem para o agente
    prompt = f"""
Você é um agente inteligente atuando no setor público.

Texto do documento:
{ocr_text}

Localização GPS:
{gps_location}

Metadados:
{json.dumps(document_metadata)}

Por favor, identifique o tipo de documento, partes envolvidas e sugira a próxima ação:
- Redigir minuta?
- Criar termo?
- Gerar relatório?
- Encaminhar para outro órgão?
"""

    try:
        # Chamada para o agente de IA no Amazon Bedrock
        response = bedrock_runtime.invoke_agent(
            agentId=AGENT_ID,
            sessionId=context.aws_request_id,  # ID de sessão único para a execução atual
            input={
                "text": prompt
            }
        )

        logger.info("Resposta do agente: %s", json.dumps(response))

        # Retorna a resposta do agente para a próxima etapa da Step Function
        return {
            "statusCode": 200,
            "actionSuggestion": response['output']['text']  # A sugestão do agente
        }

    except ClientError as e:
        logger.error(f"Erro ao invocar agente Bedrock: {e}")
        return {
            "statusCode": 500,
            "error": str(e)
        }

# Caso o agente sugira uso de LLM nacional (ex: BERTimbau), a função pode ser adaptada assim:
def call_bertimbau_llm(ocr_text):
    """
    Exemplo de função para invocar o modelo BERTimbau fine-tuned via SageMaker Endpoint.
    """
    sagemaker_runtime = boto3.client('sagemaker-runtime')

    endpoint_name = os.environ.get("BERTIMBAU_ENDPOINT")

    response = sagemaker_runtime.invoke_endpoint(
        EndpointName=endpoint_name,
        ContentType="application/json",
        Body=json.dumps({"text": ocr_text})
    )

    result = json.loads(response['Body'].read())
    return result["classification"]

def decide_and_route_action(agent_response: dict, document_text: str, metadata: dict):
    """
    Analisa a resposta do agente de IA (Bedrock Agent) e decide a próxima ação com base na intenção sugerida.
    
    Se o agente indicar a necessidade de análise jurídica mais aprofundada com LLM nacional (ex: BERTimbau), 
    a função irá invocar o endpoint SageMaker correspondente.

    Parâmetros:
        agent_response (dict): Resposta JSON do Bedrock Agent
        document_text (str): Texto OCR extraído do documento
        metadata (dict): Metadados do documento, como GPS e tipo

    Retorna:
        dict: Resultado da ação executada (ex: resposta gerada, análise, etc.)
    """
    intent = agent_response.get("intent", "").lower()
    rationale = agent_response.get("reasoning", "")
    
    print(f"[INFO] Intent detectada: {intent}")
    print(f"[INFO] Justificativa do agente: {rationale}")

    # Caso o agente sugira uso de LLM nacional para análise jurídica aprofundada
    if "usar modelo nacional" in rationale or "bertimbau" in rationale or "modelo jurídico brasileiro" in rationale:
        print("[INFO] Agente sugeriu uso do modelo BERTimbau no SageMaker.")
        response = call_bertimbau_sagemaker(document_text, metadata)
        return {
            "model_used": "bertimbau",
            "output": response
        }
    
    # Outros casos: deixar a ação padrão do agente prevalecer
    action = agent_response.get("action", "generate_response")
    if action == "generate_response":
        response = agent_response.get("generated_text", "Sem resposta gerada.")
        return {
            "model_used": "bedrock_agent",
            "output": response
        }
    else:
        print(f"[WARN] Ação desconhecida do agente: {action}")
        return {
            "model_used": "bedrock_agent",
            "output": f"Ação não reconhecida: {action}"
        }
   
def call_bertimbau_sagemaker(document_text: str, metadata: dict):
    """
    Invoca o modelo BERTimbau fine-tuned via SageMaker Endpoint para análise jurídica aprofundada.
    
    Parâmetros:
        document_text (str): Texto OCR extraído do documento
        metadata (dict): Metadados do documento, como GPS e tipo

    Retorna:
        dict: Resultado da análise jurídica realizada pelo modelo BERTimbau
    """
    sagemaker_runtime = boto3.client('sagemaker-runtime')
    endpoint_name = os.environ.get("BERTIMBAU_ENDPOINT")

    payload = {
        "text": document_text,
        "metadata": metadata
    }

    response = sagemaker_runtime.invoke_endpoint(
        EndpointName=endpoint_name,
        ContentType="application/json",
        Body=json.dumps(payload)
    )

    result = json.loads(response['Body'].read())
    return result

# Inicializa o cliente do SageMaker Runtime para chamadas de inferência
sagemaker_runtime = boto3.client('sagemaker-runtime')

# Nome do endpoint do modelo BERTimbau no SageMaker, configurável por variável de ambiente
BERTIMBAU_ENDPOINT = os.environ.get("BERTIMBAU_ENDPOINT", "bertimbau-endpoint")

def AnaliseBERTimbau(texto: str) -> dict:
    """
    Envia um texto para análise pelo modelo BERTimbau no SageMaker e retorna a resposta estruturada.
    """
    # Monta o payload em formato JSON para envio ao modelo
    payload = json.dumps({ "text": texto })

    # Realiza a chamada ao endpoint do SageMaker que hospeda o BERTimbau
    response = sagemaker_runtime.invoke_endpoint(
        EndpointName=BERTIMBAU_ENDPOINT,
        ContentType="application/json",
        Accept="application/json",
        Body=payload,
    )

    # Lê o corpo da resposta (stream) retornada pela inferência
    response_body = response["Body"].read().decode("utf-8")

    # Converte a string JSON em dicionário Python
    result = json.loads(response_body)

    return result

# Exemplo de uso em uma chamada condicional (isso pode estar dentro da lógica do decide_and_route_action)
if __name__ == "__main__":
    exemplo_texto = "Sentença judicial do TRF-4 relacionada à previdência social."
    resultado = AnaliseBERTimbau(exemplo_texto)
    print(json.dumps(resultado, indent=2, ensure_ascii=False))
    """
    Tool_OCR: Recebe um documento (PDF ou imagem base64) e retorna o texto extraído.    
    """
    # Decodifica o documento base64
    try:        
        file_bytes = base64.b64decode(event['document_base64'])     
    except Exception as e:
        return {
            "statusCode": 400,
            "error": f"Erro ao decodificar base64: {str(e)}"
        }   
        
def consulta_agente_claude3(prompt):
    bedrock_runtime = boto3.client('bedrock-runtime')
    
    body = {
        "prompt": prompt,
        "max_tokens_to_sample": 512,
        "temperature": 0.5
    }

    response = bedrock_runtime.invoke_model(
        modelId="anthropic.claude-3-sonnet-20240229-v1:0",
        body=json.dumps(body),
        contentType="application/json",
        accept="application/json"
    )

    result = json.loads(response['body'].read().decode())
    resposta_texto = result.get('completion', '').strip()

    # Verifica se o Claude sugeriu usar o modelo BERTimbau
    usar_bertimbau = 'bertimbau' in resposta_texto.lower()
    return resposta_texto, usar_bertimbau
