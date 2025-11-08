#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Tool_CNPJ_Query_v2.py
Versão v2 do módulo de consulta CNPJ para IABS Multitenant SaaS.

Objetivo:
- Receber payload no formato Step Function 2STE (Parâmetros de saída para Event 2STE.txt)
- Normalizar/validar CNPJ
- Consultar fontes externas (simulado) como Receita Federal / Gov.br / CADIN
- Persistir resultado em DynamoDB / S3 (simulado se boto3 não disponível)
- Publicar notificação para TOOL_Corpus via SNS (IABS_KBUPDATE_SNS_ARN)
- Enviar falhas para DLQ (SQS) e aplicar retry exponencial

Como usar:
- Em desenvolvimento, setar SIMULATE=1 no ambiente (padrao).
- Em produção, configurar credenciais AWS e variaveis de ambiente adequadas.

Campos esperados do evento (mínimo recomendado vindo do 2STE):
- TenantID, CaseID, DocumentID, ProcessType, SubType, WorkflowARN, CorrelationID, Timestamp, UserID, Payload (contendo 'cnpj' ou 'document' com cnpj)

Autor: IABS-Labs
"""

from __future__ import annotations
import os
import json
import time
import re
import uuid
import logging
from typing import Dict, Any, Optional, Tuple

# tenta importar boto3; se não disponível, roda em modo SIMULATE
try:
    import boto3
except Exception:
    boto3 = None  # boto3 pode ser None em ambiente de desenvolvimento sem AWS

# -------------------- CONFIGURAÇÃO via ENV --------------------
SIMULATE = os.getenv'(\"SIMULATE\", \"1\") == \"1\")  
# modo simulado por padrão
AWS_REGION = os.getenv(\"AWS_REGION\", \"sa-east-1\")

# Recursos AWS (nome de tabelas / tópicos / buckets configuráveis)
DDB_TABLE = os.getenv(\"IABS_CNPJ_DDB_TABLE\", \"IABS_CNPJ_R''esults\")
S3_BUCKET = os.getenv(\"IABS_CNPJ_S3_BUCKET\", \"iabs-cnpj-results\")
IABS_KBUPDATE_SNS_ARN = os.getenv(\"IABS_KBUPDATE_SNS_ARN\")  # tópico do TOOL_Corpus para indexação
DLQ_SQS_URL = os.getenv(\"IABS_CNPJ_DLQ_SQS_URL\")  # URL da fila de DLQ SQS (opcional)

# Logging
logging.basicConfig()
logger = logging.getLogger(\"Tool_CNPJ_Query_v2\")
logger.setLevel(os.getenv(\"LOG_LEVEL\", \"INFO\"))

# -------------------- UTILITÁRIOS --------------------

def _now_iso() -> str:
    \"\"\"Retorna timestamp ISO UTC\"\"\"
    return time.strftime(\"%Y-%m-%dT%H:%M:%SZ\", time.gmtime())

def _gen_id(prefix: str = \"CNPJQ\") -> str:
    \"\"\"Gera ID curto único para rastreamento\"\"\"
    return f\"{prefix}-{uuid.uuid4().hex[:8]}\"

# -------------------- VALIDAÇÃO E NORMALIZAÇÃO CNPJ --------------------

def normalize_cnpj(cnpj: str) -> str:
    \"\"\"Remove caracteres nao numéricos e formata (sem máscara)\"\"\"
    if not cnpj:
        return \"\"
    cleaned = re.sub(r\"\\D\", \"\", str(cnpj))
    return cleaned

def is_valid_cnpj(cnpj: str) -> bool:
    \"\"\"Validação simples do CNPJ (algoritmo módulo 11). Retorna True/False.\"\"\"
    c = normalize_cnpj(cnpj)
    if len(c) != 14 or not c.isdigit():
        return False
    # rejeita sequencias repetidas (ex: 000...)
    if c == c[0] * 14:
        return False
    def _calc(digs):
        s = 0
        tamanho = len(digs)
        peso = list(range(tamanho-7, 1, -1)) + list(range(9, 1, -1))
        for d, p in zip(digs, peso):
            s += int(d) * p
        r = s % 11
        return '0' if r < 2 else str(11 - r)
    n1 = c[:12] + _calc(c[:12])
    n2 = c[:12] + _calc(c[:12]) + _calc(n1)
    return c == n2

# -------------------- FUNÇÕES DE RETRY E DLQ --------------------

def retry_call(func, retries: int = 3, backoff_in_seconds: int = 2, *args, **kwargs):
    \"\"\"Executa chamada com retries exponenciais. Retorna o resultado ou levanta a exceção.\"\"\"
    attempt = 0
    while True:
        try:
            return func(*args, **kwargs)
        except Exception as e:
            attempt += 1
            logger.warning(\"Tentativa %d falhou: %s\", attempt, str(e))
            if attempt >= retries:
                logger.error(\"Max retries alcançado: %s\", str(e))
                raise
            sleep = backoff_in_seconds * (2 ** (attempt - 1))
            time.sleep(sleep)

def send_to_dlq(event: Dict[str, Any], error_message: str) -> None:
    \"\"\"Envio do evento com erro para DLQ (SQS) caso configurada.\"\"\"
    if SIMULATE or boto3 is None or not DLQ_SQS_URL:
        logger.info(\"[SIM] send_to_dlq: %s | error=%s\", event.get(\"CaseID\"), error_message)
        return
    sqs = boto3.client(\"sqs\", region_name=AWS_REGION)
    payload = {\"original_event\": event, \"error_message\": error_message, \"timestamp\": _now_iso()}
    sqs.send_message(QueueUrl=DLQ_SQS_URL, MessageBody=json.dumps(payload, ensure_ascii=False))

# -------------------- FUNÇÕES DE PERSISTÊNCIA --------------------

def persist_to_dynamodb(record: Dict[str, Any]) -> None:
    \"\"\"Persiste resultado em DynamoDB (ou simula)\"\"\"
    if SIMULATE or boto3 is None:
        logger.info(\"[SIM] persist_to_dynamodb: %s\", record.get(\"id\"))
        return
    ddb = boto3.resource(\"dynamodb\", region_name=AWS_REGION)
    table = ddb.Table(DDB_TABLE)
    table.put_item(Item=record)

def persist_to_s3(tenant_id: str, record: Dict[str, Any]) -> str:
    \"\"\"Persiste JSON no S3 (retorna chave)\"\"\"
    key = f\"{tenant_id or 'unknown'}/cnpj/{int(time.time())}_{_gen_id()}.json\"
    if SIMULATE or boto3 is None:
        logger.info(\"[SIM] persist_to_s3 -> %s\", key)
        return f\"[SIMULATE]s3://{S3_BUCKET}/{key}\"
    s3 = boto3.client(\"s3\", region_name=AWS_REGION)
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=json.dumps(record, ensure_ascii=False).encode(\"utf-8\"), ContentType=\"application/json\")
    return f\"s3://{S3_BUCKET}/{key}\"

def publish_sns(topic_arn: str, message: Dict[str, Any]) -> None:
    \"\"\"Publica mensagem no SNS (ou simula)\"\"\"
    if not topic_arn:
        logger.debug(\"SNS topic not configured; skipping publish\")
        return
    if SIMULATE or boto3 is None:
        logger.info(\"[SIM] publish_sns -> %s | message_id=%s\", topic_arn, _gen_id(\"MSG\"))
        return
    sns = boto3.client(\"sns\", region_name=AWS_REGION)
    sns.publish(TopicArn=topic_arn, Message=json.dumps(message, ensure_ascii=False))

# -------------------- CONSULTAS A FONTES EXTERNAS (SIMULADAS) --------------------

def query_external_source(source: str, cnpj: str) -> Dict[str, Any]:
    \"\"\"Consulta mock a fontes externas. Em produção, implementar integrações reais (SERPRO/Sefaz/Receita/etc.).\"\"\"
    # aqui colocamos respostas simuladas por fonte
    cleaned = normalize_cnpj(cnpj)
    if not cleaned:
        raise ValueError(\"CNPJ vazio para consulta externa\")
    # Simulação simples baseada no final do CNPJ
    try:
        suffix = int(cleaned[-2:])
    except Exception:
        suffix = 0
    resp = {}
    # Fonte 'receita' (Dados básicos)
    if source == \"receita\" or source == \"all\" or source == \"rf\":
        resp.update({
            \"CNPJ\": cleaned,
            \"RazaoSocial\": f\"Empresa Exemplo Suffix{suffix}\",
            \"NomeFantasia\": f\"Exemplo {suffix}\",
            \"Situacao\": \"ATIVA\" if suffix % 3 != 0 else \"BAIXADA\",
            \"DataSituacao\": \"2020-01-15\",
            \"Fonte\": \"Receita Federal\",
            \"CNAE\": \"6201-5/00\"
        })
    # Fonte 'govbr' (servicos gov.br / cadastros)
    if source == \"govbr\" or source == \"all\":
        gov = {
            \"RegistroGov\": True if suffix % 2 == 0 else False,
            \"Restricoes\": [] if suffix % 5 else [\"Pendencia cadastral\"],
            \"Fonte_gov\": \"Gov.br\"
        }
        resp.update(gov)
    # Fonte 'cadin' (restricoes)
    if source == \"cadin\" or source == \"all\":
        cad = {
            \"Cadin\": True if suffix % 7 == 0 else False,
            \"Fonte_cadin\": \"CADIN\"
        }
        resp.update(cad)
    return resp

# -------------------- FUNÇÃO PRINCIPAL: HANDLER --------------------

REQUIRED_2STE_FIELDS = [\"TenantID\", \"CaseID\", \"DocumentID\", \"ProcessType\", \"Timestamp\"]

def lambda_handler(event: Dict[str, Any], context: Optional[Any] = None) -> Dict[str, Any]:
    \"\"\"Handler compatível com Step Functions INTEGRATION_EXTERNA e com invocação direta.\"\"\"
    logger.info(\"Lambda invoked; SIMULATE=%s\", SIMULATE)
    # aceita payload direto ou encapsulado em 'payload'
    payload = event.get(\"payload\") or event
    # valida campos mínimos para rastreabilidade
    missing = [f for f in REQUIRED_2STE_FIELDS if not payload.get(f)]
    if missing:
        logger.warning(\"Campos 2STE faltando: %s\", missing)
        # não necessariamente falha; continua com o que tem, mas marca no log
    # extrai cnpj do payload (pode vir em payload['cnpj'] ou payload['document']['cnpj'] ou Metadata)
    cnpj = payload.get(\"cnpj\") or (payload.get(\"document\") or {}).get(\"cnpj\") or (payload.get(\"Metadata\") or {}).get(\"cnpj\") or \"\"
    normalized = normalize_cnpj(cnpj)
    valid = is_valid_cnpj(normalized) if normalized else False

    # prepara registro base
    record_id = _gen_id(\"CNPJQ\")
    base_record = {
        \"id\": record_id,
        \"TenantID\": payload.get(\"TenantID\"),
        \"CaseID\": payload.get(\"CaseID\"),
        \"DocumentID\": payload.get(\"DocumentID\"),
        \"ProcessType\": payload.get(\"ProcessType\"),
        \"CorrelationID\": payload.get(\"CorrelationID\"),
        \"ReceivedTimestamp\": payload.get(\"Timestamp\") or _now_iso(),
        \"QueryTimestamp\": _now_iso(),
        \"InputCNPJRaw\": cnpj,
        \"CNPJ\": normalized,
        \"IsValidCNPJ\": valid
    }

    # se cnpj inválido, persiste e retorna erro amigável
    if not normalized or not valid:
        base_record.update({\"status\": \"INVALID_CNPJ\"})
        try:
            persist_to_dynamodb(base_record)
            s3key = persist_to_s3(base_record.get(\"TenantID\"), base_record)
            base_record[\"S3Key\"] = s3key
        except Exception as e:
            logger.exception(\"Erro ao persistir registro invalido: %s\", e)
        # enviar para DLQ para auditoria/triagem caso seja necessário
        try:
            send_to_dlq(payload, \"Invalid CNPJ or missing input\")
        except Exception:
            logger.exception(\"Falha ao enviar para DLQ (continuando)\")
        return {\"statusCode\": 400, \"body\": {\"message\": \"CNPJ inválido ou ausente\", \"details\": base_record}}

    # consulta fontes (retry com backoff)
    try:
        # consulta 'receita' e 'govbr' por default; pode ser parametrizado via payload['Sources']
        sources = payload.get(\"Sources\") or [\"receita\", \"govbr\", \"cadin\"]
        aggregated = {}
        for src in sources:
            try:
                res = retry_call(query_external_source, 2, 1, src, normalized)
                aggregated[src] = res
            except Exception as ex_src:
                logger.exception(\"Falha ao consultar fonte %s: %s\", src, ex_src)
                aggregated[src] = {\"error\": str(ex_src)}
    except Exception as e:
        logger.exception(\"Erro geral em consultas externas: %s\", e)
        # persistir falha e enviar para DLQ
        base_record.update({\"status\": \"ERROR_EXTERNAL_CALL\", \"error\": str(e)})
        persist_to_dynamodb(base_record)
        send_to_dlq(payload, str(e))
        return {\"statusCode\": 502, \"body\": {\"message\": \"Erro em consultas externas\", \"details\": str(e)}}

    # agrega resultado final
    final_result = {
        \"id\": record_id,
        \"TenantID\": base_record[\"TenantID\"],
        \"CaseID\": base_record[\"CaseID\"],
        \"DocumentID\": base_record[\"DocumentID\"],
        \"CNPJ\": normalized,
        \"AggregatedSources\": aggregated,
        \"IsValidCNPJ\": True,
        \"QueryTimestamp\": _now_iso(),
        \"ProcessedAt\": _now_iso()
    }

    # persistência e notificação
    try:
        persist_to_dynamodb({**base_record, **{\"status\": \"COMPLETED\", \"result_summary\": {k: aggregated[k].get(\"Situacao\") or aggregated[k].get(\"RegistroGov\") or None for k in aggregated}})
    except Exception:
        logger.exception(\"Falha writing DDB (continuing)\")

    try:
        s3_key = persist_to_s3(base_record.get(\"TenantID\"), final_result)
        final_result[\"S3Key\"] = s3_key
    except Exception:
        logger.exception(\"Falha writing S3 (continuing)\")

    # notificacao para TOOL_Corpus (indexacao / KB)
    try:
        publish_sns(IABS_KBUPDATE_SNS_ARN, {\"action\": \"cnpj_lookup\", \"tenant\": base_record.get(\"TenantID\"), \"case_id\": base_record.get(\"CaseID\"), \"document_id\": base_record.get(\"DocumentID\"), \"cnpj\": normalized, \"s3_key\": final_result.get(\"S3Key\")})
    except Exception:
        logger.exception(\"Falha ao publicar SNS (continuing)\")

    # retorno para o invocador (Step Function)
    response_body = {
        \"status\": \"ok\",
        \"id\": record_id,
        \"TenantID\": final_result[\"TenantID\"],
        \"CaseID\": final_result[\"CaseID\"],
        \"DocumentID\": final_result[\"DocumentID\"],
        \"CNPJ\": normalized,
        \"AggregatedSources\": aggregated,
        \"S3Key\": final_result.get(\"S3Key\"),
        \"ProcessedAt\": final_result.get(\"ProcessedAt\")
    }

    logger.info(\"Consulta CNPJ completa: %s\", record_id)
    return {\"statusCode\": 200, \"body\": response_body}

# -------------------- ENTRYPOINT PARA TESTE LOCAL --------------------
if __name__ == \"__main__\":
    # exemplo de evento em formato 2STE.txt adaptado
    sample = {
        \"TenantID\": \"TJ-SP\",
        \"CaseID\": \"JUD-2025-1001\",
        \"DocumentID\": \"DOC-CNPJ-001\",
        \"ProcessType\": \"Judicial\",
        \"Timestamp\": _now_iso(),
        \"UserID\": \"system_test\",
        \"cnpj\": \"12.345.678/0001-90\"
    }
    out = lambda_handler(sample, None)
    print(json.dumps(out, indent=2, ensure_ascii=False))
    