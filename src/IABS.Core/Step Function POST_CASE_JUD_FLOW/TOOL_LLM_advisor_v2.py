#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_LLM_advisor_v2.py

Agente LLM Bedrock para IABS Multitenant SaaS
- Recebe consulta natural (ex: "Quais precedentes se aplicam a este caso?")
- Recupera contexto do caso (TenantID, CaseID, ProcessType)
- Chama TOOL_PrecedentResolver_v2 (HTTP ou Lambda)
- Constrói prompt contextual e chama Amazon Bedrock (invoke_model)
- Combina respostas (Precedents + LLM) e calcula confidence
- Se confidence baixa, sugere/aciona TOOL_HITL_v4 via SNS
- Persiste auditoria em DynamoDB e publica métricas no CloudWatch

Uso: deploy como AWS Lambda (handler = lambda_handler)
Autor: Aurora StarChain / IABS
Versão: 2.0
"""

# ---------- imports ----------
import os
import json
import time
import logging
import uuid
from typing import Dict, Any, List, Optional, Tuple
from datetime import datetime

import boto3
from botocore.exceptions import ClientError, BotoCoreError
import requests  # usado para HTTP para PrecedentResolver (faça bundle se necessário)

# ---------- configuração / env ----------
# Nome da tabela DynamoDB onde auditar queries LLM
LLM_AUDIT_TABLE = os.getenv("LLM_AUDIT_TABLE", "IABS_LLM_Audit")
# Endpoint HTTP do TOOL_PrecedentResolver_v2 (preferido)
PRECEDENT_RESOLVER_HTTP = os.getenv("PRECEDENT_RESOLVER_HTTP", "")  # e.g. https://api.example.com/precedent/resolver
# Fallback Lambda name (invocar via boto3 Lambda.invoke)
PRECEDENT_RESOLVER_LAMBDA = os.getenv("PRECEDENT_RESOLVER_LAMBDA", "")  # e.g. "TOOL_PrecedentResolver_v2"
# Bedrock model id / name (modelo a ser invocado)
BEDROCK_MODEL_ID = os.getenv("BEDROCK_MODEL_ID", "anthropic.claude-v2")  # exemplo
# Parâmetros do Bedrock (tempo, temperatura, etc.)
BEDROCK_TEMPERATURE = float(os.getenv("BEDROCK_TEMPERATURE", "0.0"))
BEDROCK_MAX_TOKENS = int(os.getenv("BEDROCK_MAX_TOKENS", "1024"))
# SNStopic para notificar TOOL_HITL_v4 (quando confidence baixa)
HITL_SNS_ARN = os.getenv("HITL_SNS_ARN", "")
# Thresholds
CONFIDENCE_THRESHOLD_HIGH = float(os.getenv("CONFIDENCE_THRESHOLD_HIGH", "0.8"))  # >= alta confiança
CONFIDENCE_THRESHOLD_LOW = float(os.getenv("CONFIDENCE_THRESHOLD_LOW", "0.6"))    # < baixa confiança => HITL
# Bucket para salvar relatórios/respostas (opcional)
LLM_RESPONSES_S3 = os.getenv("LLM_RESPONSES_S3", "")
# CloudWatch namespace
CLOUDWATCH_NAMESPACE = os.getenv("CLOUDWATCH_NAMESPACE", "IABS/LLM")
# Região AWS
AWS_REGION = os.getenv("AWS_REGION", boto3.session.Session().region_name or "us-east-1")
# Modo simulate (não chama Bedrock/Resolver, útil para dev)
SIMULATE = os.getenv("SIMULATE", "false").lower() == "true"

# ---------- logging ----------
logger = logging.getLogger("LLM_Bedrock_v2")
log_level = os.getenv("LOG_LEVEL", "INFO")
logger.setLevel(log_level)

# ---------- boto3 clients ----------
_session = boto3.session.Session(region_name=AWS_REGION)
dynamodb = _session.resource("dynamodb")
ddb_client = _session.client("dynamodb")
sns = _session.client("sns")
lambda_client = _session.client("lambda")
cloudwatch = _session.client("cloudwatch")
# bedrock-runtime client (nome do serviço pode variar conforme SDK)
try:
    bedrock = _session.client("bedrock-runtime")
except Exception:
    # se não houver bedrock client (ex: local dev), definimos None e usamos SIMULATE
    bedrock = None

# ---------- helpers utilitários ----------
def now_iso() -> str:
    """Retorna timestamp ISO UTC."""
    return datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")

def gen_id(prefix: str = "llm") -> str:
    """Gera ID curto para auditoria."""
    return f"{prefix}_{uuid.uuid4().hex[:8]}"

def put_audit(entry: Dict[str, Any]) -> bool:
    """
    Persiste um registro de auditoria em DynamoDB (se configurado).
    entry: dicionário com dados de auditoria (prompt, response, tokens, confidence, user...)
    """
    if SIMULATE:
        logger.info("SIMULATE put_audit: %s", entry)
        return True
    table_name = LLM_AUDIT_TABLE
    if not table_name:
        logger.debug("Nenhuma tabela LLM_AUDIT_TABLE configurada.")
        return False
    try:
        table = dynamodb.Table(table_name)
        # adiciona PK simples
        item = entry.copy()
        item["PK"] = f"LLMAUDIT#{entry.get('AuditID', gen_id('audit'))}"
        item["Timestamp"] = now_iso()
        table.put_item(Item=item)
        logger.debug("Audit persisted PK=%s", item["PK"])
        return True
    except ClientError as e:
        logger.exception("Erro ao gravar audit: %s", e)
        return False

def put_response_s3(key: str, body: str) -> Optional[str]:
    """Grava resposta em S3 (opcional). Retorna s3://url ou None."""
    if SIMULATE:
        logger.info("SIMULATE put_response_s3 key=%s", key)
        return None
    if not LLM_RESPONSES_S3:
        return None
    s3_client = _session.client("s3")
    try:
        s3_client.put_object(Bucket=LLM_RESPONSES_S3, Key=key, Body=body.encode("utf-8"), ContentType="application/json")
        s3_url = f"s3://{LLM_RESPONSES_S3}/{key}"
        return s3_url
    except ClientError:
        logger.exception("Erro ao salvar resposta em S3")
        return None

def publish_metric(name: str, value: float, dimensions: List[Dict[str, str]] = None):
    """Publica métrica simples no CloudWatch."""
    if SIMULATE:
        logger.debug("SIMULATE publish_metric %s=%s", name, value)
        return
    try:
        metric = {"MetricName": name, "Value": float(value), "Unit": "None"}
        if dimensions:
            metric["Dimensions"] = dimensions
        cloudwatch.put_metric_data(Namespace=CLOUDWATCH_NAMESPACE, MetricData=[metric])
    except Exception:
        logger.exception("Erro CloudWatch put_metric_data")

# ---------- Precedent Resolver integration ----------
def call_precedent_resolver(params: Dict[str, Any], timeout_seconds: int = 8) -> Dict[str, Any]:
    """
    Chama o TOOL_PrecedentResolver_v2 preferencialmente via HTTP (API Gateway).
    Se PRECEDENT_RESOLVER_HTTP não estiver configurado, tenta invocar Lambda (se configurado).
    Retorna dict com estrutura:
    {
       "Precedents": [
           {"CaseID":"JDC-001", "Similarity":0.91, "Resolution":"Deferido", "Link":"..."},
           ...
       ],
       "Meta": {...}
    }
    """
    # modo simulate: retorna mock
    if SIMULATE:
        logger.info("SIMULATE call_precedent_resolver")
        return {"Precedents": [{"CaseID":"MOCK-1","Similarity":0.85,"Resolution":"Deferido","Link":"http://mock"}], "Meta": {"source":"SIM"}}

    # Primeiro: HTTP
    if PRECEDENT_RESOLVER_HTTP:
        try:
            headers = {"Content-Type":"application/json"}
            # se houver autenticacao, poderia ser inserida aqui (Bearer, API Key, etc.)
            resp = requests.post(PRECEDENT_RESOLVER_HTTP, json=params, timeout=timeout_seconds, headers=headers)
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as e:
            logger.exception("Erro HTTP PrecedentResolver: %s", e)
            # continuar para fallback

    # Segundo: Lambda invoke
    if PRECEDENT_RESOLVER_LAMBDA:
        try:
            payload = {"message": params}
            resp = lambda_client.invoke(FunctionName=PRECEDENT_RESOLVER_LAMBDA, InvocationType="RequestResponse", Payload=json.dumps(payload))
            body = resp.get("Payload").read()
            return json.loads(body)
        except Exception as e:
            logger.exception("Erro invocando Lambda PrecedentResolver: %s", e)

    # Fallback: retorno vazio com indicação
    logger.warning("Nenhum PrecedentResolver disponível; retornando resultado vazio.")
    return {"Precedents": [], "Meta": {"source":"none"}}

# ---------- Bedrock integration ----------
def call_bedrock(prompt: str, model_id: str = BEDROCK_MODEL_ID, temperature: float = BEDROCK_TEMPERATURE, max_tokens: int = BEDROCK_MAX_TOKENS) -> Dict[str, Any]:
    """
    Invoca o modelo Bedrock com prompt e parâmetros.
    Retorna dict com campos { "text": "...", "metadata": {...}, "llm_confidence": maybe_float }
    Observação: 'bedrock-runtime' API pode variar; aqui usamos invoke_model interface genérica.
    """
    # simulate mode
    if SIMULATE or bedrock is None:
        logger.info("SIMULATE call_bedrock (model=%s)", model_id)
        # resposta simulada curta
        return {"text": "Resposta simulada do LLM: Foram encontrados precedentes relevantes. Verifique anexos.", "llm_confidence": 0.75, "meta": {"simulated": True}}

    # chamada real ao bedrock runtime
    try:
        # payload shape depende do modelo; usando padrão text generation
        response = bedrock.invoke_model(
            modelId=model_id,
            contentType="application/json",
            accept="application/json",
            body=json.dumps({
                "input": prompt,
                "temperature": temperature,
                "max_tokens": max_tokens
            })
        )
        # resposta pode vir em streaming; aqui parseamos corpo simples
        body = response.get("body")
        if isinstance(body, (bytes, bytearray)):
            body = body.decode("utf-8")
        # Muitos runtimes retornam JSON com 'output' ou 'content'; adaptamos conforme necessário
        try:
            parsed = json.loads(body)
            # Tentativa de extrair texto:
            text = parsed.get("output", parsed.get("body", parsed.get("text", "")))
            # Algumas impls devolvem estrutura complexa; tentamos pegar primeira string se for lista
            if isinstance(text, list):
                text = " ".join([str(t) for t in text])
            # extrair confidence se presente
            llm_conf = parsed.get("confidence") or parsed.get("meta", {}).get("confidence")
        except Exception:
            # se body não for JSON
            text = str(body)
            llm_conf = None
        return {"text": text, "llm_confidence": float(llm_conf) if llm_conf else None, "raw": body}
    except (ClientError, BotoCoreError) as e:
        logger.exception("Erro ao invocar Bedrock: %s", e)
        # retorna fallback
        return {"text": "Erro ao consultar LLM (bedrock).", "llm_confidence": 0.0, "error": str(e)}

# ---------- Prompt template ----------
PROMPT_TEMPLATE = """
Você é um assistente jurídico institucional do sistema IABS.
Contexto do caso:
- TenantID: {TenantID}
- CaseID: {CaseID}
- ProcessType: {ProcessType}
- Resumo rápido do caso: {CaseSummary}

Lista de precedentes (resumidos) fornecidos pelo PrecedentResolver:
{PrecedentList}

Pergunta do usuário:
{UserQuestion}

Instruções:
1) Forneça uma resposta clara e concisa, indicando quais precedentes parecem mais aplicáveis e por quê.
2) Se houver incerteza, diga explicitamente e recomende HITL (revisão humana).
3) Inclua uma pequena justificativa legal (2-3 linhas) baseada nos precedentes.
4) Ao final, retorne um campo 'SuggestedAction' com um dos valores: [\"ApplyPrecedent\",\"HITLReview\",\"FurtherInvestigation\"].
"""

def build_prompt(context: Dict[str, Any], precedents: List[Dict[str, Any]], user_question: str) -> str:
    """
    Constroi o prompt inserindo os precedentes formatados.
    precedents: lista com dicts contendo CaseID, Similarity, Resolution, Link, Notes...
    """
    # preparar listagem formatada
    if not precedents:
        precedents_text = "Nenhum precedente encontrado pelo resolver."
    else:
        lines = []
        for p in precedents:
            sim = p.get("Similarity")
            lines.append(f"- {p.get('CaseID','?')} (sim={sim:.2f}) -> {p.get('Resolution','')} Link: {p.get('Link','-')}")
        precedents_text = "\n".join(lines)

    case_summary = context.get("CaseSummary") or context.get("CaseText", "Sem resumo fornecido.")
    prompt = PROMPT_TEMPLATE.format(
        TenantID=context.get("TenantID","UNKNOWN"),
        CaseID=context.get("CaseID","UNKNOWN"),
        ProcessType=context.get("ProcessType","UNKNOWN"),
        CaseSummary=case_summary,
        PrecedentList=precedents_text,
        UserQuestion=user_question
    )
    return prompt

# ---------- Confidence calculation ----------
def calculate_confidence(llm_conf: Optional[float], precedents: List[Dict[str, Any]]) -> float:
    """
    Calcula score de confiança combinado:
    - usa llm_conf (0..1) se presente
    - usa média de Similarity dos precedentes (0..1)
    - combina via média ponderada (pesos configuráveis)
    """
    # extrair média de similarity
    if precedents:
        sims = [float(p.get("Similarity", 0.0)) for p in precedents]
        avg_sim = sum(sims) / len(sims)
    else:
        avg_sim = 0.0

    # pesos (poderiam ser ENV)
    w_llm = 0.5
    w_sim = 0.5

    llm_val = llm_conf if llm_conf is not None else 0.5  # se LLM não reporta confiança, assumir mediana
    combined = (w_llm * llm_val) + (w_sim * avg_sim)
    # garantir 0..1
    combined = max(0.0, min(1.0, combined))
    return combined

# ---------- HITL notification ----------
def notify_hitl(payload: Dict[str, Any]) -> bool:
    """
    Publica mensagem para tópico SNS que o TOOL_HITL_v4 subscreve/observa.
    payload deve conter TenantID, CaseID, AuditID, Reason, SuggestedAction.
    """
    if SIMULATE:
        logger.info("SIMULATE notify_hitl payload=%s", payload)
        return True
    if not HITL_SNS_ARN:
        logger.warning("HITL_SNS_ARN não configurado; não será enviado HITL.")
        return False
    try:
        resp = sns.publish(TopicArn=HITL_SNS_ARN, Message=json.dumps(payload, ensure_ascii=False), Subject=f"IABS HITL Request {payload.get('TenantID')} {payload.get('CaseID')}")
        logger.info("HITL notification published MessageId=%s", resp.get("MessageId"))
        return True
    except ClientError:
        logger.exception("Erro publish HITL SNS")
        return False

# ---------- Core orchestration ----------
def handle_query(event_payload: Dict[str, Any]) -> Dict[str, Any]:
    """
    Orquestra todo o fluxo:
    1) Recebe input com campos: TenantID, CaseID, ProcessType, CaseSummary (opcional), UserQuestion
    2) Chama PrecedentResolver
    3) Constrói prompt e chama Bedrock
    4) Calcula confiança combinada
    5) Se confiança baixa, publica HITL
    6) Persiste auditoria e retorna resposta estruturada
    """
    # extrair campos e normalizar
    tenant = event_payload.get("TenantID", "UNKNOWN")
    case_id = event_payload.get("CaseID", "UNKNOWN")
    process_type = event_payload.get("ProcessType", "UNKNOWN")
    case_summary = event_payload.get("CaseSummary", event_payload.get("CaseText", ""))
    user_question = event_payload.get("UserQuestion", "Quais precedentes se aplicam a este caso?")

    # gerar audit id
    audit_id = gen_id("audit")

    # preparar params para PrecedentResolver
    resolver_params = {
        "TenantID": tenant,
        "CaseID": case_id,
        "ProcessType": process_type,
        "MaxResults": event_payload.get("MaxResults", 10),
        "SimilarityThreshold": event_payload.get("SimilarityThreshold", 0.6),
        # opcional: incluir o texto do caso para parser interno
        "CaseText": case_summary
    }

    # tempo inicio
    t0 = time.time()

    # 1) chamar PrecedentResolver
    try:
        resolver_resp = call_precedent_resolver(resolver_params)
    except Exception as e:
        # garantir que havemos retorno coerente
        logger.exception("Erro ao chamar PrecedentResolver: %s", e)
        resolver_resp = {"Precedents": [], "Meta": {"error": str(e)}}

    precedents = resolver_resp.get("Precedents", [])

    # 2) montar prompt
    context = {"TenantID": tenant, "CaseID": case_id, "ProcessType": process_type, "CaseSummary": case_summary}
    prompt = build_prompt(context, precedents, user_question)

    # 3) chamar Bedrock LLM
    try:
        llm_resp = call_bedrock(prompt)
    except Exception as e:
        logger.exception("Erro ao chamar Bedrock: %s", e)
        llm_resp = {"text": "Erro no LLM", "llm_confidence": 0.0, "error": str(e)}

    llm_text = llm_resp.get("text", "")
    llm_conf_raw = llm_resp.get("llm_confidence")

    # 4) calcular confiança combinada
    combined_conf = calculate_confidence(llm_conf_raw, precedents)

    # 5) decidir ação sugerida (se LLM já retornou SuggestedAction dentro do texto, tentar extrair)
    # tentamos parse simples: procurar palavras "HITL", "FurtherInvestigation", etc.
    suggested_action = None
    text_lower = llm_text.lower() if isinstance(llm_text, str) else ""
    if "hitl" in text_lower or "revisão humana" in text_lower or combined_conf < CONFIDENCE_THRESHOLD_LOW:
        suggested_action = "HITLReview"
    elif combined_conf >= CONFIDENCE_THRESHOLD_HIGH:
        suggested_action = "ApplyPrecedent"
    else:
        suggested_action = "FurtherInvestigation"

    # 6) preparar resposta estruturada
    response = {
        "AuditID": audit_id,
        "TenantID": tenant,
        "CaseID": case_id,
        "ProcessType": process_type,
        "UserQuestion": user_question,
        "PrecedentResolverMeta": resolver_resp.get("Meta", {}),
        "Precedents": precedents,
        "LLMText": llm_text,
        "LLMRaw": llm_resp.get("raw"),
        "LLMConfidence": llm_conf_raw,
        "CombinedConfidence": round(float(combined_conf), 4),
        "SuggestedAction": suggested_action,
        "Timestamp": now_iso(),
        "ElapsedMs": int((time.time() - t0) * 1000)
    }

    # 7) se baixa confiança, notificar HITL (assincrono)
    if suggested_action == "HITLReview":
        hitl_payload = {
            "AuditID": audit_id,
            "TenantID": tenant,
            "CaseID": case_id,
            "ProcessType": process_type,
            "Reason": "low_confidence" if combined_conf < CONFIDENCE_THRESHOLD_LOW else "llm_requested",
            "CombinedConfidence": combined_conf,
            "LLMText": llm_text,
            "PrecedentsCount": len(precedents),
            "Timestamp": now_iso()
        }
        try:
            notify_hitl(hitl_payload)
            response["HITLNotified"] = True
        except Exception:
            logger.exception("Falha ao notificar HITL")
            response["HITLNotified"] = False

    # 8) persistir auditoria (prompt/resposta/resolver metadata)
    audit_entry = {
        "AuditID": audit_id,
        "TenantID": tenant,
        "CaseID": case_id,
        "ProcessType": process_type,
        "Prompt": prompt[:4000],  # truncar para evitar Tabela muito grande
        "LLMText": llm_text[:4000],
        "LLMConfidence": llm_conf_raw,
        "CombinedConfidence": combined_conf,
        "PrecedentsCount": len(precedents),
        "ResolverMeta": resolver_resp.get("Meta", {}),
        "SuggestedAction": suggested_action,
        "ElapsedMs": response["ElapsedMs"]
    }
    put_audit(audit_entry)

    # 9) publicar métricas basicas
    publish_metric("LLMQueryElapsedMs", response["ElapsedMs"], [{"Name": "Tenant", "Value": tenant}])
    publish_metric("LLMCombinedConfidence", combined_conf, [{"Name": "Tenant", "Value": tenant}])
    publish_metric("LLMPrecedentCount", len(precedents), [{"Name": "Tenant", "Value": tenant}])

    # 10) opcional: salvar resposta curta em S3
    try:
        s3_key = f"llm_responses/{tenant}/{case_id}/{audit_id}.json"
        s3_ref = put_response_s3(s3_key, json.dumps(response, ensure_ascii=False))
        if s3_ref:
            response["ResponseS3"] = s3_ref
    except Exception:
        logger.exception("Erro salvando resposta em S3")

    return response

# ---------- Lambda handler ----------
def lambda_handler(event: Dict[str, Any], context=None) -> Dict[str, Any]:
    """
    Handler Lambda.
    Aceita:
      - evento direto com campos TenantID, CaseID, ProcessType, CaseSummary, UserQuestion
      - ou evento SNS com Records -> Sns -> Message (JSON)
    Retorna JSON estruturado com resposta do LLM e metadata.
    """
    logger.info("LLM_Bedrock_v2 invoked")
    # extrair mensagens (SNS envelope ou invocacao direta)
    messages = []
    if event.get("Records") and event["Records"][0].get("Sns"):
        # SNS envelope
        for rec in event["Records"]:
            try:
                body = rec["Sns"]["Message"]
                payload = json.loads(body)
            except Exception:
                payload = {"UserQuestion": str(body)}
            messages.append(payload)
    else:
        # invocacao direta
        if "messages" in event and isinstance(event["messages"], list):
            messages = event["messages"]
        else:
            messages = [event]

    # processar apenas a primeira mensagem para API sync (poderia iterar)
    payload = messages[0] if messages else {}
    try:
        resp = handle_query(payload)
        return {"statusCode": 200, "body": json.dumps(resp, ensure_ascii=False)}
    except Exception as e:
        logger.exception("Erro no handler LLM_Bedrock_v2: %s", e)
        # retornar erro padronizado
        return {"statusCode": 500, "body": json.dumps({"error": str(e)}, ensure_ascii=False)}

# ---------- execução local (para dev) ----------
if __name__ == "__main__":
    # exemplo de teste local
    sample = {
        "TenantID": "TRF3",
        "CaseID": "JDC-2025-010",
        "ProcessType": "Judicial",
        "CaseSummary": "Resumo do caso: pedido de reconhecimento de tempo especial por exposição a agentes químicos.",
        "UserQuestion": "Quais precedentes se aplicam a este caso? Indique os mais relevantes."
    }
    print(json.dumps(handle_query(sample), indent=2, ensure_ascii=False))
# ---------- Fim do arquivo LLM_Bedrock_v2.py ----------