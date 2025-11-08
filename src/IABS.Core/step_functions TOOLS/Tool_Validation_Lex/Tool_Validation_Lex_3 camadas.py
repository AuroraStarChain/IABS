#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_Validation_Lex_3_camadas
Versão compatível com o padrão 2STE
Pipeline:
  - Camada 0: Amazon Comprehend (entidades, PII, classificação)
  - Camada 1: BERTimbau (SageMaker) – análise objetiva
  - Camada 2: Bedrock LLM (Claude/Titan) – explicação executiva contextual
"""

import json
import boto3
import os
import uuid
from datetime import datetime
from botocore.exceptions import ClientError

# -------------------------
# Configurações e Clientes AWS
# -------------------------
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
sagemaker = boto3.client("sagemaker-runtime", region_name=AWS_REGION)
bedrock = boto3.client("bedrock-runtime", region_name=AWS_REGION)
lambda_client = boto3.client("lambda", region_name=AWS_REGION)
s3 = boto3.client("s3", region_name=AWS_REGION)
sns = boto3.client("sns", region_name=AWS_REGION)
comprehend = boto3.client("comprehend", region_name=AWS_REGION)

# Variáveis de ambiente configuráveis
BERTIMBAU_ENDPOINT = os.getenv("BERTIMBAU_ENDPOINT", "bertimbau-endpoint")
BEDROCK_MODEL = os.getenv("BEDROCK_MODEL", "anthropic.claude-3-sonnet-20240229-v1:0")
TOOL_RAG_QUERY_ARN = os.getenv("TOOL_RAG_QUERY_ARN", "Tool_RAG_Query")
SNS_TOPIC_ERRORS = os.getenv("TOPIC_ARN_ERRORS")
COMPREHEND_DOC_CLASSIFIER_ARN = os.getenv("COMPREHEND_CLASSIFIER_ARN")  # opcional

# -------------------------
# Função auxiliar com tratamento de erros
# -------------------------
def safe_invoke(fn, *args, **kwargs):
    """
    Executa chamadas AWS com tratamento genérico de erro.
    Retorna None em caso de falha.
    """
    try:
        return fn(*args, **kwargs)
    except ClientError as e:
        print(f"[AWS ERROR] {e}")
        return None
    except Exception as e:
        print(f"[GENERIC ERROR] {e}")
        return None

# -------------------------
# Camada 0 - Análise com Amazon Comprehend
# -------------------------
def analisar_com_comprehend(texto: str, idioma="pt"):
    """
    Detecta entidades, PII e classificação (se configurado) usando Comprehend.
    """
    resultado = {"entities": [], "pii": [], "classification": []}

    try:
        # Detecta entidades
        ent_resp = safe_invoke(comprehend.detect_entities, Text=texto, LanguageCode=idioma)
        if ent_resp and "Entities" in ent_resp:
            resultado["entities"] = ent_resp["Entities"]

        # Detecta PII
        pii_resp = safe_invoke(comprehend.detect_pii_entities, Text=texto, LanguageCode=idioma)
        if pii_resp and "Entities" in pii_resp:
            resultado["pii"] = pii_resp["Entities"]

        # Classificação customizada
        if COMPREHEND_DOC_CLASSIFIER_ARN:
            cls_resp = safe_invoke(
                comprehend.classify_document,
                Text=texto,
                EndpointArn=COMPREHEND_DOC_CLASSIFIER_ARN
            )
            if cls_resp and "Classes" in cls_resp:
                resultado["classification"] = cls_resp["Classes"]

    except Exception as e:
        print(f"[Comprehend] falha: {e}")

    return resultado

# -------------------------
# Camada 1 - Análise com BERTimbau (SageMaker)
# -------------------------
def analisar_com_bertimbau(texto: str, tipo_doc: str):
    """
    Classificação objetiva do texto jurídico usando modelo BERTimbau via SageMaker.
    """
    payload = {"inputs": texto, "tipo_doc": tipo_doc}
    try:
        resp = sagemaker.invoke_endpoint(
            EndpointName=BERTIMBAU_ENDPOINT,
            ContentType="application/json",
            Body=json.dumps(payload)
        )
        result = json.loads(resp["Body"].read())
        return {
            "conformidade": result.get("conformidade", []),
            "nao_conformidade": result.get("nao_conformidade", []),
            "entidades": result.get("entidades", [])
        }
    except Exception as e:
        print(f"[BERTimbau] erro: {e}")
        return {}

# -------------------------
# Camada 2 - Explicação executiva com Bedrock
# -------------------------
def analisar_com_bedrock(texto: str, tipo_doc: str, referencias_legais, achados_bertimbau, achados_comprehend):
    """
    Consolida achados objetivos (BERTimbau) + linguísticos (Comprehend)
    e gera narrativa executiva via LLM do Bedrock.
    """
    prompt = f"""
Você é um assistente jurídico especializado em legislação brasileira.
Documento recebido: {tipo_doc}

Texto:
{texto}

Achados objetivos (BERTimbau):
{json.dumps(achados_bertimbau, ensure_ascii=False)}

Achados linguísticos (Comprehend):
{json.dumps(achados_comprehend, ensure_ascii=False)}

Referências legais e jurisprudência (RAG):
{json.dumps(referencias_legais, ensure_ascii=False)}

Tarefas:
1. Liste pontos de conformidade e não conformidade.
2. Sugira recomendações.
3. Destaque possíveis riscos de LGPD a partir de PII detectado.
4. Forneça uma explicação executiva.

Responda em JSON com: conformidade, nao_conformidade, recomendacoes, explicacao.
"""
    try:
        response = bedrock.invoke_model(
            modelId=BEDROCK_MODEL,
            body=json.dumps({
                "anthropic_version": "bedrock-2023-05-31",
                "max_tokens": 1000,
                "temperature": 0,
                "messages": [{"role": "user", "content": prompt}]
            })
        )
        raw = json.loads(response["body"].read())
        return json.loads(raw.get("content", [{}])[0].get("text", "{}"))
    except Exception as e:
        print(f"[Bedrock] erro: {e}")
        return {
            "conformidade": achados_bertimbau.get("conformidade", []),
            "nao_conformidade": achados_bertimbau.get("nao_conformidade", []),
            "recomendacoes": [],
            "explicacao": "Fallback devido a falha no Bedrock"
        }

# -------------------------
# Função principal Lambda Handler
# -------------------------
def lambda_handler(event, context):
    """
    Função principal compatível com padrão 2STE.
    Orquestra as 3 camadas e retorna saída estruturada.
    """
    try:
        # ========= PARÂMETROS DE ENTRADA =========
        case_id = event.get("CaseID", str(uuid.uuid4()))
        tenant_id = event.get("TenantID", "unknown")
        user_id = event.get("UserID", None)
        document_id = event.get("DocumentID", f"lex_{uuid.uuid4()}")
        process_type = event.get("ProcessType", "Outro")
        subtype = event.get("SubType", event.get("tipo_documento", "Outro"))
        texto = event.get("texto_juridico")
        s3_key = event.get("S3Key")
        metadata = event.get("Metadata", {})

        workflow_arn = event.get("WorkflowARN", "arn:aws:states:::default")
        config_source = event.get("ConfigSource", "Global")
        version = event.get("Version", "1.0")

        correlation_id = str(uuid.uuid4())
        timestamp = datetime.utcnow().isoformat() + "Z"

        if not texto and not s3_key:
            return {"statusCode": 400, "body": json.dumps({"erro": "texto_juridico ou S3Key obrigatório"})}

        # ========= OBTENÇÃO DO TEXTO =========
        if not texto and s3_key:
            bucket, key = s3_key.split("/", 1)
            obj = s3.get_object(Bucket=bucket, Key=key)
            texto = obj["Body"].read().decode("utf-8")

        # ========= CAMADA 0: COMPREHEND =========
        achados_comprehend = analisar_com_comprehend(texto)

        # ========= CAMADA 1: BERTIMBAU =========
        achados_bertimbau = analisar_com_bertimbau(texto, subtype)

        # ========= REFERÊNCIAS LEGAIS =========
        # (Aqui pode ser chamada ao Tool_RAG_Query - mock por enquanto)
        referencias_legais = {"status": "mock", "refs": ["Art. 12 LGPD", "STJ Resp 123456"]}

        # ========= CAMADA 2: BEDROCK =========
        resultado_final = analisar_com_bedrock(texto, subtype, referencias_legais, achados_bertimbau, achados_comprehend)

        # ========= SAÍDA NO PADRÃO 2STE =========
        agent_trace = f"Pipeline executado: Comprehend + BERTimbau + Bedrock para {process_type}/{subtype}"

        output = {
            "status": "SUCCESS",
            "CaseID": case_id,
            "TenantID": tenant_id,
            "UserID": user_id,
            "ProcessType": process_type,
            "SubType": subtype,
            "PROCESS_TYPE_RULES": "Validação jurídica contextual via 3 camadas",
            "DocumentID": document_id,
            "S3Key": s3_key,
            "Metadata": metadata,
            "WorkflowARN": workflow_arn,
            "ConfigSource": config_source,
            "Version": version,
            "CorrelationID": correlation_id,
            "Timestamp": timestamp,
            "AgentTrace": agent_trace,
            "Comprehend_Achados": achados_comprehend,
            "BERTimbau_Achados": achados_bertimbau,
            "ReferenciasLegais": referencias_legais,
            "Resultado": resultado_final
        }

        return {"statusCode": 200, "body": json.dumps(output, ensure_ascii=False)}

    except Exception as e:
        # Publica falhas em SNS se configurado
        if SNS_TOPIC_ERRORS:
            sns.publish(TopicArn=SNS_TOPIC_ERRORS, Message=json.dumps({"erro": str(e), "evento": event}))
        return {"statusCode": 500, "body": json.dumps({"erro": str(e)})}

