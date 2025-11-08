#!/usr/bin/env python3  # Shebang opcional para execuções locais via CLI (não usado pela Lambda)
# -*- coding: utf-8 -*-  # Garante que o arquivo interprete acentos corretamente em execuções locais/CI

"""
iabs_ai_analysis_agent_v2.py
-------------------------------------------------------------
Agente de Análise IABS que:
- Extrai texto do evento (suporta 'text', 'body' JSON string e 'documento_base64')
- Gera análise com LLM (Claude 3 no AWS Bedrock)
- Faz logging estruturado (JSON) para CloudWatch
- Retorna saída padronizada para Step Functions / API Gateway

Este arquivo contém comentários detalhados em praticamente todas as linhas
para facilitar leitura e manutenção em IDEs.
"""

import os  # Acesso a variáveis de ambiente e utilidades de sistema
import json  # Serialização e desserialização de JSON
import base64  # Decodificação de conteúdo Base64 (quando input vier em documento_base64)
import binascii  # Exceções específicas para Base64 inválido
import logging  # Infraestrutura de logs (direcionados ao CloudWatch em Lambda)
import uuid  # Geração de correlation_id para rastreabilidade ponta-a-ponta
from datetime import datetime  # Timestamps ISO 8601 em logs/retornos
import boto3  # SDK oficial AWS para Python
from botocore.config import Config  # Config avançada do cliente (retries, timeouts)
from botocore.exceptions import BotoCoreError, ClientError  # Exceções específicas AWS

# =========================
# Configurações & Constantes
# =========================

APP_NAME = os.getenv("APP_NAME", "iabs_ai_analysis_agent_v2")  # Nome lógico do app para logs
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")  # Região padrão (pode ser sobrescrita por env)
MODEL_ID = os.getenv("BEDROCK_MODEL_ID", "anthropic.claude-3-sonnet-20240229-v1:0")  # Modelo Claude 3 Sonnet
MAX_TOKENS = int(os.getenv("MAX_TOKENS", "1024"))  # Limite de tokens da resposta do LLM
TEMPERATURE = float(os.getenv("TEMPERATURE", "0.2"))  # Temperatura de amostragem (0 = determinístico)
READ_TIMEOUT = int(os.getenv("READ_TIMEOUT", "20"))  # Timeout de leitura da chamada ao Bedrock
CONNECT_TIMEOUT = int(os.getenv("CONNECT_TIMEOUT", "5"))  # Timeout de conexão
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))  # Re tentativas de rede padrão botocore

# =========================
# Logger estruturado (JSON)
# =========================

logger = logging.getLogger(APP_NAME)  # Cria/obtém logger com o nome do app
if not logger.handlers:  # Evita duplicar handlers em ambientes que recarregam o módulo
    handler = logging.StreamHandler()  # Envia logs para stdout (capturado pelo CloudWatch)
    formatter = logging.Formatter('%(message)s')  # Não formata; passaremos JSON pronto em message
    handler.setFormatter(formatter)  # Aplica formatter "bruto"
    logger.addHandler(handler)  # Anexa o handler ao logger
logger.setLevel(os.getenv("LOG_LEVEL", "INFO"))  # Define nível via env (INFO como default)

def json_log(level: str, message: str, **kwargs) -> None:
    """
    Emite um log estruturado em JSON para facilitar busca/parse no CloudWatch/OpenSearch.
    level: 'INFO' | 'ERROR' | 'WARNING' | 'DEBUG'
    message: texto principal do log
    kwargs: pares chave-valor adicionais a serem incluídos no JSON
    """
    payload = {  # Monta o objeto base do log
        "ts": datetime.utcnow().isoformat(),  # Timestamp em UTC no padrão ISO 8601
        "level": level,  # Nível do log
        "app": APP_NAME,  # Nome lógico da aplicação
        "message": message  # Mensagem principal do log
    }
    payload.update(kwargs or {})  # Mescla campos adicionais (ex.: correlation_id, event_keys)
    line = json.dumps(payload, ensure_ascii=False)  # Serializa como JSON (mantém acentos)
    # Direciona para o método correto do logger conforme nível:
    if level == "ERROR":
        logger.error(line)
    elif level == "WARNING":
        logger.warning(line)
    elif level == "DEBUG":
        logger.debug(line)
    else:
        logger.info(line)

# ===========================================
# Cliente do Bedrock com configuração robusta
# ===========================================

boto_config = Config(  # Define política de retries e timeouts na camada HTTP
    retries={"max_attempts": MAX_RETRIES, "mode": "standard"},  # Re tentativas de rede
    read_timeout=READ_TIMEOUT,  # Timeout na leitura da resposta
    connect_timeout=CONNECT_TIMEOUT  # Timeout na conexão
)

bedrock_runtime = boto3.client(  # Instancia o cliente do Bedrock Runtime
    service_name="bedrock-runtime",  # Serviço alvo
    region_name=AWS_REGION,  # Região na qual o serviço será invocado
    config=boto_config  # Config avançada aplicada
)

# ========================================================
# Utilitário: extrair texto do evento em múltiplos formatos
# ========================================================

def extract_text_from_event(event: dict) -> str:
    """
    Tenta extrair texto do evento em diferentes convenções:
    - event["text"]: texto in natura
    - event["documento_base64"]: base64 de texto (UTF-8)
    - event["body"]: string JSON (ex.: API Gateway) contendo {"text": "..."} ou {"documento_base64": "..."}
    Retorna string de texto pronta para análise (ou lança ValueError se nada válido for encontrado).
    """
    # Primeiro, tenta pegar o campo direto "text"
    text = event.get("text")  # Pode ser None
    if isinstance(text, str) and text.strip():  # Se é string e não vazia
        return text  # Retorna imediatamente

    # Depois, tenta o campo "documento_base64"
    b64 = event.get("documento_base64")  # Pode ser None
    if isinstance(b64, str) and b64.strip():  # Se veio algo
        try:
            decoded = base64.b64decode(b64, validate=True)  # Tenta decodificar validando alfabeto/base
            return decoded.decode("utf-8")  # Converte bytes para string UTF-8
        except (binascii.Error, UnicodeDecodeError) as e:  # Base64 inválido ou bytes não-UTF8
            raise ValueError(f"documento_base64 inválido: {str(e)}")  # Propaga erro amigável

    # Por fim, tenta extrair do "body" (padrão de API Gateway/Lambda proxy)
    body = event.get("body")  # Pode ser string JSON ou já dicionário
    if body:
        try:
            body_dict = json.loads(body) if isinstance(body, str) else body  # Normaliza para dict
        except json.JSONDecodeError as e:
            raise ValueError(f"Corpo 'body' não é JSON válido: {str(e)}")  # Erro de parse
        # Tenta as mesmas chaves dentro do body
        if isinstance(body_dict, dict):
            # Prioriza 'text' se existir
            inner_text = body_dict.get("text")
            if isinstance(inner_text, str) and inner_text.strip():
                return inner_text
            # Se não, tenta 'documento_base64' dentro do body
            inner_b64 = body_dict.get("documento_base64")
            if isinstance(inner_b64, str) and inner_b64.strip():
                try:
                    decoded = base64.b64decode(inner_b64, validate=True)
                    return decoded.decode("utf-8")
                except (binascii.Error, UnicodeDecodeError) as e:
                    raise ValueError(f"documento_base64 inválido no 'body': {str(e)}")

    # Se chegou aqui, nenhuma forma conhecida foi encontrada
    raise ValueError("Entrada inválida: informe 'text' ou 'documento_base64' (direto ou dentro de 'body').")

# ========================================================
# Montagem do prompt e invocação do Claude 3 via Bedrock
# ========================================================

def build_prompt(text: str) -> str:
    """
    Monta um prompt claro e objetivo para o modelo Claude 3.
    Pode ser customizado para diferentes domínios/regulamentações.
    """
    # Prompt orienta o modelo sobre o papel, tarefas e formato esperado da resposta
    return (
        "Você é um agente de análise jurídica e compliance do sistema IABS.\n"
        "Analise o texto a seguir considerando contexto brasileiro (LGPD e boas práticas):\n"
        "1) Resumo objetivo do conteúdo\n"
        "2) Riscos/alertas regulatórios (se houver)\n"
        "3) Pontos que exigem verificação humana\n"
        "4) Recomendações práticas\n\n"
        f"TEXTO:\n{text}"
    )

def call_bedrock_claude(prompt: str, correlation_id: str) -> str:
    """
    Invoca o modelo Claude 3 (via Bedrock) com o prompt fornecido
    e retorna o texto de análise.
    """
    # Monta payload no formato Anthropic/Bedrock (mensagens)
    body = {
        "anthropic_version": "bedrock-2023-05-31",  # Versão do contrato com a API Bedrock/Anthropic
        "max_tokens": MAX_TOKENS,                   # Limita tamanho da resposta para custos/performance
        "temperature": TEMPERATURE,                 # Controla criatividade vs. determinismo
        "messages": [                               # Conversa no formato 'messages'
            {
                "role": "user",                     # Uma única mensagem do usuário com o prompt
                "content": [
                    {"type": "text", "text": prompt}
                ]
            }
        ]
    }

    try:
        # Log estruturado antes da chamada (útil para rastrear SLAs)
        json_log("INFO", "Invocando Bedrock Claude", correlation_id=correlation_id, model_id=MODEL_ID)

        # Chama o endpoint do Bedrock
        response = bedrock_runtime.invoke_model(
            modelId=MODEL_ID,                       # Modelo configurado via env
            body=json.dumps(body),                  # Serializa payload como JSON string
            contentType="application/json",         # Tipo de conteúdo enviado
            accept="application/json"               # Tipo de conteúdo esperado na resposta
        )

        # Lê o corpo (stream) e converte para dict Python
        payload = json.loads(response["body"].read())

        # Extrai o texto da primeira parte do conteúdo (contrato Anthropic)
        content = payload.get("content", [])        # Lista de blocos de conteúdo
        text = ""
        if content and isinstance(content, list):   # Garante lista não vazia
            first = content[0]                      # Normalmente há um único bloco
            text = first.get("text", "") or ""      # Extrai campo 'text' (se existir)

        # Log de sucesso pós chamada
        json_log("INFO", "Resposta recebida do Bedrock", correlation_id=correlation_id, chars=len(text))

        # Retorna texto puro (ou vazio se não houver)
        return text.strip()

    except (BotoCoreError, ClientError) as aws_err:
        # Erros de rede/serviço AWS são capturados aqui
        json_log("ERROR", "Erro AWS ao invocar Bedrock", correlation_id=correlation_id, error=str(aws_err))
        raise  # Relevanta para que o handler trate e retorne 500

    except Exception as e:
        # Qualquer outra exceção inesperada
        json_log("ERROR", "Erro inesperado ao invocar Bedrock", correlation_id=correlation_id, error=str(e))
        raise  # Relevanta para que o handler trate e retorne 500

# =========================
# Lambda Handler (entrada)
# =========================

def lambda_handler(event, context):
    """
    Ponto de entrada da AWS Lambda.
    Aceita diferentes formatos de input e retorna análise gerada por LLM.
    """
    # Gera um correlation_id único (ou aproveita o aws_request_id se disponível)
    correlation_id = getattr(context, "aws_request_id", None) or str(uuid.uuid4())

    # Log inicial com metadados do evento (mas sem despejar o documento completo)
    json_log(
        "INFO",
        "Execução iniciada",
        correlation_id=correlation_id,
        event_keys=list(event.keys()) if isinstance(event, dict) else "not-a-dict"
    )

    # Health-check simples: se vier { "ping": true }, responde 200 de imediato
    if isinstance(event, dict) and event.get("ping") is True:
        json_log("INFO", "Ping recebido", correlation_id=correlation_id)
        return {
            "statusCode": 200,  # HTTP 200 OK
            "headers": {"Content-Type": "application/json"},  # Cabeçalhos úteis para API Gateway
            "body": json.dumps({"pong": True, "correlation_id": correlation_id}, ensure_ascii=False)  # Resposta JSON
        }

    try:
        # Extrai/decodifica texto do evento (pode lançar ValueError se faltar input)
        text = extract_text_from_event(event)

        # Opcional: truncar para evitar payloads gigantescos em logs/LLM (segurança/custo)
        # Aqui não truncamos o texto enviado ao LLM; apenas evitamos logá-lo por completo.

        # Monta prompt claro e objetivo para o LLM
        prompt = build_prompt(text)

        # Chama o Bedrock (Claude 3) para gerar a análise
        analysis = call_bedrock_claude(prompt, correlation_id=correlation_id)

        # Monta payload de saída padronizado (bom para Step Functions/APIs)
        result = {
            "correlation_id": correlation_id,              # Para rastrear a execução ponta-a-ponta
            "model_id": MODEL_ID,                          # Modelo efetivamente usado
            "timestamp": datetime.utcnow().isoformat(),    # Carimbo de tempo da geração
            "analysis": analysis or "",                    # Texto da análise (pode ser vazio)
        }

        # Log final de sucesso
        json_log("INFO", "Execução concluída com sucesso", correlation_id=correlation_id, analysis_chars=len(analysis or ""))

        # Retorna resposta HTTP 200 com JSON no body (padrão API Gateway/Lambda Proxy)
        return {
            "statusCode": 200,
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps(result, ensure_ascii=False)
        }

    except ValueError as user_err:
        # Erros de entrada inválida (ex.: base64 inválido, campos ausentes)
        json_log("WARNING", "Erro de validação de entrada", correlation_id=correlation_id, error=str(user_err))
        return {
            "statusCode": 400,  # HTTP 400 Bad Request
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"error": str(user_err), "correlation_id": correlation_id}, ensure_ascii=False)
        }

    except Exception as e:
        # Erros inesperados (runtime, rede, serviço externo)
        json_log("ERROR", "Falha interna no processamento", correlation_id=correlation_id, error=str(e))
        return {
            "statusCode": 500,  # HTTP 500 Internal Server Error
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"error": "Erro interno ao processar a análise.", "correlation_id": correlation_id}, ensure_ascii=False)
        }

# ============================================
# Execução local opcional (para testes manuais)
# ============================================

if __name__ == "__main__":  # Só executa este bloco quando rodar python iabs_ai_analysis_agent_v2.py localmente
    # Exemplo simples de evento local simulando chamada com texto in natura
    _event = {
        "text": "A presente petição inicial trata de ação de cobrança referente a contrato de prestação de serviços..."
    }

    # Simula um contexto mínimo com aws_request_id (para logs coerentes)
    class _Ctx: aws_request_id = str(uuid.uuid4())

    # Executa o handler e imprime o resultado no terminal
    resp = lambda_handler(_event, _Ctx())
    print("\n--- RESPOSTA (CLI) ---")
    print(json.dumps(resp, indent=2, ensure_ascii=False))
import re  # Expressões regulares para validação de base64
import random  # Para gerar jitter na lógica de backoff exponencial     