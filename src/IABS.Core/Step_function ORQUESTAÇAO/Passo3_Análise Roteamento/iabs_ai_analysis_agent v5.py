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

# Novas variáveis para BERTimbau e roteamento
USE_BERTIMBAU = os.getenv("USE_BERTIMBAU", "true").lower() == "true"
BERTIMBAU_THRESHOLD = float(os.getenv("BERTIMBAU_THRESHOLD", "0.7"))  # Confiança mínima
BERTIMBAU_ENDPOINT = os.getenv("BERTIMBAU_ENDPOINT", "https://bertimbau-api.example.com/predict")
MAX_DOC_LENGTH = int(os.getenv("MAX_DOC_LENGTH", "2000"))  # Para análise BERTimbau

# Variáveis multitenant
TENANT_HEADER = os.getenv("TENANT_HEADER", "x-tenant-id")
DEFAULT_TENANT = os.getenv("DEFAULT_TENANT", "default")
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
        "tenant_id": tenant_id or "unknown"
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
# Cliente Bedrock com cache por tenant
# =========================
_bedrock_clients = {}

def get_bedrock_client(region_name=AWS_REGION, tenant_id=None):
    """Obtém cliente Bedrock, potencialmente configurado por tenant"""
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
    tenant_id = event.get("tenant_id")
    if tenant_id:
        return str(tenant_id)
    
    headers = event.get("headers", {})
    tenant_header_key = TENANT_HEADER.lower()
    for key, value in headers.items():
        if key.lower() == tenant_header_key:
            return str(value)
    
    request_context = event.get("requestContext", {})
    authorizer = request_context.get("authorizer", {})
    if authorizer and "tenant_id" in authorizer:
        return str(authorizer["tenant_id"])
    
    if not ENABLE_TENANT_ISOLATION:
        return DEFAULT_TENANT
    
    raise ValueError("Tenant ID não fornecido e isolamento multitenant está habilitado")

def validate_tenant_access(tenant_id: str, resource_tenant_id: str) -> bool:
    """Valida se o tenant tem acesso ao recurso solicitado"""
    if not ENABLE_TENANT_ISOLATION:
        return True
    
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
# Análise com BERTimbau para documentos jurídicos
# =========================
def analyze_with_bertimbau(text: str, tenant_id: str, correlation_id: str) -> dict:
    """
    Analisa texto jurídico usando BERTimbau para classificação e extração
    de informações específicas do contexto jurídico brasileiro.
    """
    try:
        json_log("INFO", "Iniciando análise com BERTimbau", 
                correlation_id=correlation_id, 
                tenant_id=tenant_id)
        
        # Preprocessa texto para análise (limita tamanho se necessário)
        processed_text = text[:MAX_DOC_LENGTH] if len(text) > MAX_DOC_LENGTH else text
        
        # Simulação de chamada à API BERTimbau
        # Em produção, substituir por chamada real ao endpoint
        bertimbau_result = {
            "is_legal_document": True,
            "confidence": 0.85,
            "document_type": "petição_inicial",
            "key_entities": ["réu", "autor", "valor", "contrato"],
            "legal_topics": ["direito_contratual", "cobrança"],
            "risk_level": "medium",
            "recommendations": ["verificar_prazos", "analisar_documentação"]
        }
        
        json_log("INFO", "Análise BERTimbau concluída", 
                correlation_id=correlation_id, 
                tenant_id=tenant_id,
                confidence=bertimbau_result["confidence"])
        
        return bertimbau_result
        
    except Exception as e:
        json_log("ERROR", "Erro na análise BERTimbau", 
                correlation_id=correlation_id, 
                tenant_id=tenant_id,
                error=str(e))
        return None

# =========================
# Roteamento Inteligente entre Modelos
# =========================
def route_analysis(text: str, tenant_id: str, correlation_id: str) -> dict:
    """
    Decide qual modelo(s) usar baseado no conteúdo e contexto
    """
    # Se BERTimbau estiver desativado, usa apenas Claude
    if not USE_BERTIMBAU:
        json_log("INFO", "Roteamento: usando apenas Claude (BERTimbau desativado)", 
                correlation_id=correlation_id, 
                tenant_id=tenant_id)
        return {"use_bertimbau": False, "use_claude": True}
    
    # Análise inicial com BERTimbau para determinar o melhor approach
    bertimbau_analysis = analyze_with_bertimbau(text, tenant_id, correlation_id)
    
    if not bertimbau_analysis:
        json_log("WARNING", "Roteamento: usando Claude como fallback (BERTimbau falhou)", 
                correlation_id=correlation_id, 
                tenant_id=tenant_id)
        return {"use_bertimbau": False, "use_claude": True}
    
    # Estratégia de roteamento baseada na análise do BERTimbau
    routing_strategy = {
        "use_bertimbau": True,
        "use_claude": True,
        "bertimbau_confidence": bertimbau_analysis["confidence"],
        "primary_model": "claude" if bertimbau_analysis["confidence"] < BERTIMBAU_THRESHOLD else "bertimbau"
    }
    
    # Documentos jurídicos com alta confiança: BERTimbau como primário
    if (bertimbau_analysis["is_legal_document"] and 
        bertimbau_analysis["confidence"] >= BERTIMBAU_THRESHOLD):
        routing_strategy["primary_model"] = "bertimbau"
        json_log("INFO", "Roteamento: documento jurídico - BERTimbau como primário", 
                correlation_id=correlation_id, 
                tenant_id=tenant_id,
                confidence=bertimbau_analysis["confidence"])
    
    # Documentos não jurídicos ou baixa confiança: Claude como primário
    else:
        routing_strategy["primary_model"] = "claude"
        json_log("INFO", "Roteamento: documento não jurídico ou baixa confiança - Claude como primário", 
                correlation_id=correlation_id, 
                tenant_id=tenant_id,
                confidence=bertimbau_analysis.get("confidence", 0))
    
    return routing_strategy

# =========================
# Prompt LLM com contexto de tenant e análise BERTimbau
# =========================
def build_prompt(text: str, tenant_id: str, bertimbau_analysis: dict = None) -> str:
    """Constrói prompt considerando contexto do tenant e análise BERTimbau"""
    tenant_context = f"Contexto do Tenant: {tenant_id}\n"
    
    # Enriquece o prompt com insights do BERTimbau se disponível
    bertimbau_insights = ""
    if bertimbau_analysis and bertimbau_analysis.get("is_legal_document", False):
        bertimbau_insights = (
            f"\nINSIGHTS DO BERTIMBAU (modelo jurídico especializado):\n"
            f"- Tipo documental: {bertimbau_analysis.get('document_type', 'desconhecido')}\n"
            f"- Tópicos jurídicos: {', '.join(bertimbau_analysis.get('legal_topics', []))}\n"
            f"- Entidades relevantes: {', '.join(bertimbau_analysis.get('key_entities', []))}\n"
            f"- Nível de risco: {bertimbau_analysis.get('risk_level', 'desconhecido')}\n"
        )
    
    return (
        "Você é um agente de análise jurídica e compliance do sistema IABS.\n"
        f"{tenant_context}"
        "Analise o texto a seguir considerando contexto brasileiro (LGPD e boas práticas):\n"
        "1) Resumo objetivo do conteúdo\n"
        "2) Riscos/alertas regulatórios (se houver)\n"
        "3) Pontos que exigem verificação humana\n"
        "4) Recomendações práticas\n"
        f"{bertimbau_insights}\n"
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
# Lambda Handler multitenant com roteamento inteligente
# =========================
def lambda_handler(event, context):
    """Handler principal com roteamento inteligente entre Claude e BERTimbau"""
    correlation_id = getattr(context, "aws_request_id", None) or str(uuid.uuid4())
    
    try:
        tenant_id = extract_tenant_id(event, context)
        json_log("INFO", "Execução iniciada", 
                correlation_id=correlation_id, 
                tenant_id=tenant_id,
                event_keys=list(event.keys()) if isinstance(event, dict) else "not-a-dict")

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
        
        text = extract_text_from_event(event, tenant_id)
        
        # Roteamento inteligente entre modelos
        routing = route_analysis(text, tenant_id, correlation_id)
        
        analysis_result = {}
        bertimbau_analysis = None
        
        # Executa BERTimbau se configurado no roteamento
        if routing["use_bertimbau"]:
            bertimbau_analysis = analyze_with_bertimbau(text, tenant_id, correlation_id)
            analysis_result["bertimbau_analysis"] = bertimbau_analysis
        
        # Executa Claude se configurado no roteamento
        if routing["use_claude"]:
            prompt = build_prompt(text, tenant_id, bertimbau_analysis)
            claude_analysis = call_bedrock_claude(prompt, correlation_id, tenant_id)
            analysis_result["claude_analysis"] = claude_analysis
        
        # Prepara resultado final
        result = {
            "correlation_id": correlation_id,
            "tenant_id": tenant_id,
            "model_id": MODEL_ID,
            "routing_strategy": routing,
            "timestamp": datetime.utcnow().isoformat(),
            "analysis": analysis_result
        }
        
        json_log("INFO", "Execução concluída com sucesso", 
                correlation_id=correlation_id, 
                tenant_id=tenant_id,
                routing_strategy=routing)
        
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
# Execução local para testes
# =========================
if __name__ == "__main__":
    # Teste com documentos jurídicos
    test_cases = [
        {
            "tenant_id": "legal_tenant", 
            "text": "EXMO. SR. DR. JUIZ DE DIREITO DA __ VARA CÍVEL DA COMARCA DE _______. Processo nº: _______. Autor: _______. Réu: _______."
        },
        {
            "tenant_id": "commercial_tenant", 
            "text": "Contrato de prestação de serviços celebrado entre..."
        }
    ]
    
    class _Ctx: 
        aws_request_id = str(uuid.uuid4())
    
    for i, test_event in enumerate(test_cases):
        print(f"\n=== Teste {i+1} - Tenant: {test_event.get('tenant_id', 'default')} ===")
        resp = lambda_handler(test_event, _Ctx())
        print(json.dumps(resp, indent=2, ensure_ascii=False))