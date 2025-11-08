#!/usr/bin/env python3
# -*- coding: utf-8 -*- 

import os
import json
import base64
import uuid
from datetime import datetime
import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

# =========================
# Configurações via ENV com validação para multitenant
# =========================
APP_NAME = os.getenv("APP_NAME", "iabs_ai_analysis_agent_v2")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
MODEL_ID = os.getenv("BEDROCK_MODEL_ID", "anthropic.claude-3-sonnet-20240229-v1:0")
MAX_TOKENS = int(os.getenv("BEDROCK_MAX_TOKENS", "512"))
TEMPERATURE = float(os.getenv("BEDROCK_TEMPERATURE", "0.5"))
READ_TIMEOUT = int(os.getenv("READ_TIMEOUT", "20"))
CONNECT_TIMEOUT = int(os.getenv("CONNECT_TIMEOUT", "5"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))
# Novas variáveis para suporte multitenant
TENANT_HEADER = os.getenv("TENANT_HEADER", "x-tenant-id")  # Header para identificação do tenant
DEFAULT_TENANT = os.getenv("DEFAULT_TENANT", "default")     # Tenant padrão
ENABLE_TENANT_ISOLATION = os.getenv("ENABLE_TENANT_ISOLATION", "true").lower() == "true"

# =========================
# Logger estruturado para multitenant
# =========================
import logging
logger = logging.getLogger(APP_NAME)
logger.setLevel(os.getenv("LOG_LEVEL", "INFO"))
if not logger.handlers:
    handler = logging.StreamHandler()
    formatter = logging.Formatter('%(message)s')
    handler.setFormatter(formatter)
    logger.addHandler(handler)

def json_log(level: str, message: str, tenant_id: str = None, **kwargs):
    """Função de log aprimorada para contexto multitenant"""
    payload = {
        "ts": datetime.utcnow().isoformat(),
        "level": level,
        "app": APP_NAME,
        "message": message,
        "tenant_id": tenant_id or "unknown"  # Sempre inclui tenant_id nos logs
    }
    payload.update(kwargs or {})
    line = json.dumps(payload, ensure_ascii=False)
    if level == "ERROR":
        logger.error(line)
    elif level == "WARNING":
        logger.warning(line)
    elif level == "DEBUG":
        logger.debug(line)
    else:
        logger.info(line)

# =========================
# Cliente Bedrock com cache por tenant (se necessário)
# =========================
_bedrock_clients = {}  # Cache de clientes por região/tenant se necessário

def get_bedrock_client(region_name=AWS_REGION, tenant_id=None):
    """Obtém cliente Bedrock, potencialmente configurado por tenant"""
    # Em um cenário multitenant avançado, poderíamos ter configurações diferentes por tenant
    cache_key = f"{region_name}_{tenant_id or 'default'}"
    
    if cache_key not in _bedrock_clients:
        boto_config = Config(
            retries={"max_attempts": MAX_RETRIES, "mode": "standard"},
            read_timeout=READ_TIMEOUT,
            connect_timeout=CONNECT_TIMEOUT
        )
        _bedrock_clients[cache_key] = boto3.client(
            service_name="bedrock-runtime",
            region_name=region_name,
            config=boto_config
        )
    
    return _bedrock_clients[cache_key]

# =========================
# Gerenciamento de Tenants
# =========================
def extract_tenant_id(event: dict, context: any = None) -> str:
    """Extrai o ID do tenant do evento, headers ou contexto"""
    # 1. Verifica se o tenant_id está diretamente no evento
    tenant_id = event.get("tenant_id")
    if tenant_id:
        return str(tenant_id)
    
    # 2. Verifica headers HTTP (para chamadas API Gateway)
    headers = event.get("headers", {})
    tenant_header_key = TENANT_HEADER.lower()  # Headers são case-insensitive no API Gateway
    for key, value in headers.items():
        if key.lower() == tenant_header_key:
            return str(value)
    
    # 3. Verifica no contexto do autorizador (para autenticação JWT)
    request_context = event.get("requestContext", {})
    authorizer = request_context.get("authorizer", {})
    if authorizer and "tenant_id" in authorizer:
        return str(authorizer["tenant_id"])
    
    # 4. Usa tenant padrão se isolamento não estiver habilitado
    if not ENABLE_TENANT_ISOLATION:
        return DEFAULT_TENANT
    
    # 5. Não foi possível identificar o tenant
    raise ValueError("Tenant ID não fornecido e isolamento multitenant está habilitado")

def validate_tenant_access(tenant_id: str, resource_tenant_id: str) -> bool:
    """Valida se o tenant tem acesso ao recurso solicitado"""
    if not ENABLE_TENANT_ISOLATION:
        return True  # Todos têm acesso se o isolamento estiver desabilitado
    
    return tenant_id == resource_tenant_id

# =========================
# Extração de texto com validação de tenant
# =========================
def extract_text_from_event(event: dict, tenant_id: str) -> str:
    """Extrai texto do evento com contexto de tenant"""
    text = event.get("text")
    if isinstance(text, str) and text.strip():
        return text
    
    b64 = event.get("documento_base64")
    if isinstance(b64, str) and b64.strip():
        try:
            decoded = base64.b64decode(b64, validate=True)
            return decoded.decode("utf-8")
        except Exception as e:
            raise ValueError(f"documento_base64 inválido: {str(e)}")
    
    body = event.get("body")
    if body:
        try:
            body_dict = json.loads(body) if isinstance(body, str) else body
        except json.JSONDecodeError as e:
            raise ValueError(f"Corpo 'body' não é JSON válido: {str(e)}")
        
        if isinstance(body_dict, dict):
            # Verifica se o recurso pertence ao tenant
            resource_tenant = body_dict.get("tenant_id")
            if resource_tenant and not validate_tenant_access(tenant_id, resource_tenant):
                raise ValueError(f"Acesso negado ao recurso do tenant {resource_tenant}")
            
            inner_text = body_dict.get("text")
            if isinstance(inner_text, str) and inner_text.strip():
                return inner_text
            
            inner_b64 = body_dict.get("documento_base64")
            if isinstance(inner_b64, str) and inner_b64.strip():
                try:
                    decoded = base64.b64decode(inner_b64, validate=True)
                    return decoded.decode("utf-8")
                except Exception as e:
                    raise ValueError(f"documento_base64 inválido no 'body': {str(e)}")
    
    raise ValueError("Entrada inválida: informe 'text' ou 'documento_base64' (direto ou dentro de 'body').")

# =========================
# Prompt LLM com contexto de tenant
# =========================
def build_prompt(text: str, tenant_id: str) -> str:
    """Constrói prompt considerando contexto do tenant"""
    # Em um cenário real, poderíamos personalizar o prompt baseado no tenant
    tenant_context = f"Contexto do Tenant: {tenant_id}\n"
    
    return (
        "Você é um agente de análise jurídica e compliance do sistema IABS.\n"
        f"{tenant_context}"
        "Analise o texto a seguir considerando contexto brasileiro (LGPD e boas práticas):\n"
        "1) Resumo objetivo do conteúdo\n"
        "2) Riscos/alertas regulatórios (se houver)\n"
        "3) Pontos que exigem verificação humana\n"
        "4) Recomendações práticas\n\n"
        f"TEXTO:\n{text}"
    )

def call_bedrock_claude(prompt: str, correlation_id: str, tenant_id: str) -> str:
    """Chama o Bedrock Claude com contexto de tenant"""
    body = {
        "anthropic_version": "bedrock-2023-05-31",
        "max_tokens": MAX_TOKENS,
        "temperature": TEMPERATURE,
        "messages": [
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": prompt}
                ]
            }
        ]
    }
    try:
        json_log("INFO", "Invocando Bedrock Claude", 
                correlation_id=correlation_id, 
                tenant_id=tenant_id,
                model_id=MODEL_ID)
        
        # Usa cliente Bedrock específico para o tenant (se configurado)
        bedrock_client = get_bedrock_client(tenant_id=tenant_id)
        
        response = bedrock_client.invoke_model(
            modelId=MODEL_ID,
            body=json.dumps(body),
            contentType="application/json",
            accept="application/json"
        )
        payload = json.loads(response["body"].read())
        content = payload.get("content", [])
        text = ""
        if content and isinstance(content, list):
            first = content[0]
            text = first.get("text", "") or ""
        
        json_log("INFO", "Resposta recebida do Bedrock", 
                correlation_id=correlation_id, 
                tenant_id=tenant_id,
                chars=len(text))
        return text.strip()
    except Exception as e:
        json_log("ERROR", "Erro ao invocar Bedrock", 
                correlation_id=correlation_id, 
                tenant_id=tenant_id,
                error=str(e))
        raise

# =========================
# Lambda Handler multitenant
# =========================
def lambda_handler(event, context):
    """Handler principal com suporte completo a multitenancy"""
    # Gera correlation ID para rastreamento
    correlation_id = getattr(context, "aws_request_id", None) or str(uuid.uuid4())
    
    try:
        # Extrai e valida tenant ID
        tenant_id = extract_tenant_id(event, context)
        json_log("INFO", "Execução iniciada", 
                correlation_id=correlation_id, 
                tenant_id=tenant_id,
                event_keys=list(event.keys()) if isinstance(event, dict) else "not-a-dict")

        # Endpoint de health check
        if isinstance(event, dict) and event.get("ping") is True:
            return {
                "statusCode": 200,
                "headers": {"Content-Type": "application/json"},
                "body": json.dumps({
                    "pong": True, 
                    "correlation_id": correlation_id,
                    "tenant_id": tenant_id
                }, ensure_ascii=False)
            }
        
        # Processa a análise
        text = extract_text_from_event(event, tenant_id)
        prompt = build_prompt(text, tenant_id)
        analysis = call_bedrock_claude(prompt, correlation_id, tenant_id)
        
        # Prepara resultado
        result = {
            "correlation_id": correlation_id,
            "tenant_id": tenant_id,
            "model_id": MODEL_ID,
            "timestamp": datetime.utcnow().isoformat(),
            "analysis": analysis or ""
        }
        
        json_log("INFO", "Execução concluída com sucesso", 
                correlation_id=correlation_id, 
                tenant_id=tenant_id,
                analysis_chars=len(analysis or ""))
        
        return {
            "statusCode": 200,
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps(result, ensure_ascii=False)
        }
        
    except ValueError as user_err:
        json_log("WARNING", "Erro de validação de entrada", 
                correlation_id=correlation_id, 
                tenant_id=tenant_id if 'tenant_id' in locals() else "unknown",
                error=str(user_err))
        return {
            "statusCode": 400,
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps({
                "error": str(user_err), 
                "correlation_id": correlation_id,
                "tenant_id": tenant_id if 'tenant_id' in locals() else "unknown"
            }, ensure_ascii=False)
        }
    except Exception as e:
        json_log("ERROR", "Falha interna no processamento", 
                correlation_id=correlation_id, 
                tenant_id=tenant_id if 'tenant_id' in locals() else "unknown",
                error=str(e))
        return {
            "statusCode": 500,
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps({
                "error": "Erro interno ao processar a análise.", 
                "correlation_id": correlation_id,
                "tenant_id": tenant_id if 'tenant_id' in locals() else "unknown"
            }, ensure_ascii=False)
        }

# =========================
# Execução local para testes multitenant
# =========================
if __name__ == "__main__":
    # Teste com diferentes tenants
    test_cases = [
        {"tenant_id": "tenant_a", "text": "Exemplo de petição inicial de cobrança."},
        {"tenant_id": "tenant_b", "text": "Contrato de prestação de serviços."},
        {"text": "Documento sem tenant específico."}  # Usará tenant padrão
    ]
    
    class _Ctx: 
        aws_request_id = str(uuid.uuid4())
    
    for i, test_event in enumerate(test_cases):
        print(f"\n=== Teste {i+1} - Tenant: {test_event.get('tenant_id', 'default')} ===")
        resp = lambda_handler(test_event, _Ctx())
        print(json.dumps(resp, indent=2, ensure_ascii=False))