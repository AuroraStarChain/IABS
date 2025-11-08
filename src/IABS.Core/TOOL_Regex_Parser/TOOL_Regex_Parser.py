#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_Regex_Parser.py
Lambda handler para extrair campos estruturados de texto usando regex.
Projeto: IABS Multitenant SaaS
Autor: Gerado por ChatGPT (adaptar conforme necessário)
"""

import os
import json
import logging
import re
import time
import decimal
from typing import List, Dict, Any, Optional, Tuple

import boto3
from botocore.exceptions import ClientError

# -----------------------------
# Configuração e clientes AWS
# -----------------------------
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
logger = logging.getLogger("TOOL_Regex_Parser")
logger.setLevel(LOG_LEVEL)

DDB = boto3.resource("dynamodb")
S3 = boto3.client("s3")
# Clients opcionais (não habilitados por padrão)
COMPREHEND = boto3.client("comprehend") if os.getenv("ENABLE_COMPREHEND", "false").lower() == "true" else None

# Nome das tabelas/recursos (config via env)
REGEX_TABLE = os.getenv("REGEX_TABLE", "RegexLibrary")             # tabela com regex por tenant/category
OUTPUT_TABLE = os.getenv("OUTPUT_TABLE", "RegexParserOutput")     # onde gravar o JSON resultante
OUTPUT_S3_BUCKET = os.getenv("OUTPUT_S3_BUCKET", "")              # opcional: bucket para armazenar JSON
DEFAULT_REGEX_SET = os.getenv("DEFAULT_REGEX_SET", "DEFAULT")     # chave default na tabela

# Limites de segurança
MAX_PATTERN_LENGTH = int(os.getenv("MAX_PATTERN_LENGTH", "1000"))  # tamanho máximo de uma regex
MAX_MATCHES_PER_PATTERN = int(os.getenv("MAX_MATCHES_PER_PATTERN", "50"))
MAX_TOTAL_FIELDS = int(os.getenv("MAX_TOTAL_FIELDS", "200"))

# Timeout heurístico: não aplicável diretamente ao re, cuidado com padrões perigosos.
# Implementamos checagens simples para evitar padrões tipicamente perigosos.
NEGATIVE_HEURISTICS = [
    r"\(\?P<.*>.*\)\{2,}",  # exemplos de padrões possivelmente problemáticos (heurística)
    r"\.\*\*",              # sequências perigosas
    r"\(\?:.*\)\+",         # etc.
]


# -----------------------------
# Utilitários
# -----------------------------
def safe_json(obj: Any) -> Any:
    """Converte Decimal para float/int para JSON serializable (DynamoDB compat)."""
    if isinstance(obj, decimal.Decimal):
        if obj % 1 == 0:
            return int(obj)
        return float(obj)
    if isinstance(obj, dict):
        return {k: safe_json(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [safe_json(v) for v in obj]
    return obj


def load_regex_library(tenant_id: str, category: str) -> List[Dict[str, Any]]:
    """
    Carrega conjunto de regex do DynamoDB (tabela REGEX_TABLE) por TenantID e Category.
    Schema sugerido por item:
    {
      "TenantID": "TJ-SP",
      "Category": "Judicial",
      "RegexSetName": "default-v1",
      "Patterns": [
         {"field": "ProcessoNumero", "pattern": "Processo\\s+n[oºº]?\\s*[:\\-]?\\s*(\\d+[\\/\\-]\\d+)", "flags": "IGNORECASE"},
         ...
      ]
    }
    """
    if not REGEX_TABLE:
        logger.warning("REGEX_TABLE não configurada. Usando padrões embutidos (fallback).")
        return _default_regexes(category)

    table = DDB.Table(REGEX_TABLE)
    try:
        # Preferência: item com TenantID+Category
        resp = table.get_item(Key={"TenantID": tenant_id, "Category": category})
        if "Item" in resp:
            patterns = resp["Item"].get("Patterns", [])
            logger.debug("Carregado %d patterns do DynamoDB para %s/%s", len(patterns), tenant_id, category)
            return patterns

        # Fallback: global/default for category
        resp = table.get_item(Key={"TenantID": DEFAULT_REGEX_SET, "Category": category})
        if "Item" in resp:
            patterns = resp["Item"].get("Patterns", [])
            logger.debug("Carregado %d patterns DEFAULT para categoria %s", len(patterns), category)
            return patterns

    except ClientError as e:
        logger.exception("Erro ao acessar REGEX_TABLE: %s", e)

    logger.warning("Nenhum pattern encontrado no DynamoDB; usando fallback embutido.")
    return _default_regexes(category)


def _default_regexes(category: str) -> List[Dict[str, Any]]:
    """Padrões embutidos básicos por categoria (exemplos). Expandir conforme necessário."""
    if category.lower() == "judicial":
        return [
            {"field": "ProcessoNumero", "pattern": r"Processo\s*(?:n[oºº]?:?)\s*([0-9]{1,9}[\/\-][0-9]{4,})", "flags": "IGNORECASE"},
            {"field": "Vara", "pattern": r"Vara\s*[:\-]?\s*([A-Za-zÀ-ÿ0-9\s\-]+)", "flags": "IGNORECASE"},
            {"field": "Autor", "pattern": r"Autor[s]?:\s*([A-Za-zÀ-ÿ\,\.\s]+)", "flags": "IGNORECASE"},
            {"field": "Reu", "pattern": r"R[eé]u[s]?:\s*([A-Za-zÀ-ÿ\,\.\s]+)", "flags": "IGNORECASE"},
        ]
    if category.lower() == "administrativo":
        return [
            {"field": "Protocolo", "pattern": r"Protocolo\s*[:\-]?\s*([0-9]{1,10}\/[0-9]{4})", "flags": "IGNORECASE"},
            {"field": "Orgao", "pattern": r"(Secretaria|Departamento)\s+da\s+[A-Za-zÀ-ÿ\s]+", "flags": "IGNORECASE"},
        ]
    if category.lower() == "tributario":
        return [
            {"field": "AutoInfracao", "pattern": r"Auto\s+de\s+Infrac(?:ção|ao)\s*n[oº]?\s*[:\-]?\s*([0-9]{1,10})", "flags": "IGNORECASE"},
            {"field": "Valor", "pattern": r"Valor\s*[:\-]?\s*R\$?\s*([\d\.\,]+)", "flags": "IGNORECASE"},
            {"field": "DataVencimento", "pattern": r"Vencimento\s*[:\-]?\s*([0-3]?\d\/[01]?\d\/\d{4})", "flags": "IGNORECASE"},
        ]
    # Default generic patterns
    return [
        {"field": "DocumentNumber", "pattern": r"(?:N[oºº]?:|Número:?|No\.?)\s*([A-Za-z0-9\-\/]{3,40})", "flags": "IGNORECASE"},
    ]


def is_pattern_safe(pattern: str) -> bool:
    """
    Heurística simples para evitar padrões potencialmente perigosos (ReDoS / injection).
    Não é garantia completa, mas reduz riscos.
    """
    if len(pattern) > MAX_PATTERN_LENGTH:
        logger.warning("Pattern too long (%d chars)", len(pattern))
        return False
    for bad in NEGATIVE_HEURISTICS:
        if re.search(bad, pattern):
            logger.warning("Pattern failed negative heuristic: %s", bad)
            return False
    # Evitar quantificadores aninhados (heurística)
    if re.search(r"(\.\*|\.\+|\.\{)[^\)]{0,30}(\+|\*|\{)", pattern):
        # padrão heurístico que tenta detectar aninhamentos com quantificadores próximos
        logger.warning("Pattern may contain nested quantifiers")
        return False
    return True


def compile_pattern(pattern_def: Dict[str, Any]) -> Optional[re.Pattern]:
    """
    Compila pattern com flags opcionais. Retorna None se invalido.
    pattern_def: {"pattern": "...", "flags": "IGNORECASE|MULTILINE"}
    """
    pat = pattern_def.get("pattern")
    if not pat:
        return None
    if not is_pattern_safe(pat):
        return None
    flags = 0
    for f in (pattern_def.get("flags") or "").split("|"):
        f = f.strip().upper()
        if f == "IGNORECASE":
            flags |= re.IGNORECASE
        elif f == "MULTILINE":
            flags |= re.MULTILINE
        elif f == "DOTALL":
            flags |= re.DOTALL
        # adicionar conforme necessário
    try:
        compiled = re.compile(pat, flags)
        return compiled
    except re.error as e:
        logger.warning("Erro compilando regex '%s': %s", pat, e)
        return None


# -----------------------------
# Core: aplicar patterns
# -----------------------------
def apply_patterns(text: str, patterns: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Aplica lista de patterns ao texto e retorna lista de campos extraídos.
    Saída: [
      {"field": "ProcessoNumero", "value": "12345/2025", "start": 20, "end": 31, "regex": "Processo..."}
    ]
    """
    extracted: List[Dict[str, Any]] = []
    total_fields = 0

    for pat_def in patterns:
        if total_fields >= MAX_TOTAL_FIELDS:
            logger.warning("Máximo de campos extraídos atingido (%d). Parando.", MAX_TOTAL_FIELDS)
            break

        field_name = pat_def.get("field", "UNKNOWN")
        compiled = compile_pattern(pat_def)
        if compiled is None:
            logger.debug("Pattern para campo %s inválido/ignorado.", field_name)
            continue

        # Encontrar múltiplas matches (limitado)
        matches = list(compiled.finditer(text))
        if not matches:
            continue

        match_count = 0
        for m in matches:
            if match_count >= MAX_MATCHES_PER_PATTERN:
                logger.debug("Limite de matches por pattern atingido para %s", field_name)
                break
            # Prefer group(1) se existir; senão grupo 0 inteiro
            try:
                value = m.group(1) if m.lastindex and m.lastindex >= 1 else m.group(0)
            except IndexError:
                value = m.group(0)

            # Normalizações simples (ex: número com vírgula para ponto)
            if isinstance(value, str):
                value = value.strip()

            extracted.append({
                "field": field_name,
                "value": value,
                "start": m.start(),
                "end": m.end(),
                "regex_used": pat_def.get("pattern"),
                "pattern_meta": {k: v for k, v in pat_def.items() if k not in ("pattern",)},
            })
            match_count += 1
            total_fields += 1

            if total_fields >= MAX_TOTAL_FIELDS:
                break

    logger.info("Extraídos %d campos do texto", len(extracted))
    return extracted


# -----------------------------
# Persistência: DynamoDB / S3
# -----------------------------
def persist_output(record_id: str, tenant_id: str, category: str, input_meta: Dict[str, Any], extracted: List[Dict[str, Any]]) -> None:
    """
    Persiste resultado no OUTPUT_TABLE e opcionalmente em S3.
    """
    item = {
        "RecordID": record_id,
        "TenantID": tenant_id,
        "Category": category,
        "Timestamp": int(time.time()),
        "InputMeta": input_meta,
        "Extracted": extracted,
    }
    # Convertendo para serializável por DynamoDB (boto3 trata)
    try:
        if OUTPUT_TABLE:
            table = DDB.Table(OUTPUT_TABLE)
            # DynamoDB não aceita listas de dicts com tipos desconhecidos; garantir safe_json
            table.put_item(Item=safe_json(item))
            logger.debug("Resultado gravado na tabela %s (RecordID=%s)", OUTPUT_TABLE, record_id)
    except ClientError as e:
        logger.exception("Erro gravando OUTPUT_TABLE: %s", e)

    # Opcional: gravar JSON em S3
    if OUTPUT_S3_BUCKET:
        s3_key = f"regex_parser/{tenant_id}/{category}/{record_id}.json"
        try:
            S3.put_object(Bucket=OUTPUT_S3_BUCKET, Key=s3_key, Body=json.dumps(item, default=str).encode("utf-8"))
            logger.debug("Resultado gravado em S3 s3://%s/%s", OUTPUT_S3_BUCKET, s3_key)
        except ClientError as e:
            logger.exception("Erro gravando S3: %s", e)


# -----------------------------
# Função principal (Lambda handler)
# -----------------------------
def lambda_handler(event: Dict[str, Any], context=None) -> Dict[str, Any]:
    """
    Event expected to contain:
    {
      "RecordID": "uuid",
      "TenantID": "...",
      "Category": "Judicial|Administrativo|Tributario",
      "TextExtracted": "texto completo",
      "RegexPattern": optional single pattern override,
      "RegexPatternSetName": optional,
      "OtherMeta": {...}
    }
    """
    start_time = time.time()
    logger.info("TOOL_Regex_Parser invoked")

    # Validar campos obrigatórios
    record_id = event.get("RecordID") or event.get("record_id") or event.get("id")
    tenant_id = event.get("TenantID") or event.get("tenant_id") or "UNKNOWN"
    category = event.get("Category") or event.get("category") or "generic"
    text = event.get("TextExtracted") or event.get("text") or ""

    if not record_id:
        logger.error("RecordID ausente no evento. Abortando.")
        return {"status": "error", "message": "RecordID is required"}

    if not text:
        logger.warning("TextExtracted vazio. Retornando sem extração.")
        persist_output(record_id, tenant_id, category, {"note": "empty_input"}, [])
        return {"status": "ok", "record_id": record_id, "extracted_count": 0}

    # Se evento passar um RegexPattern único, usar apenas ele (override)
    override_pattern = event.get("RegexPattern")
    override_patterns = []
    if override_pattern:
        override_patterns = [{"field": event.get("RegexField", "OVERRIDE"), "pattern": override_pattern, "flags": event.get("RegexFlags", "")}]
        logger.debug("Usando pattern override enviado no evento.")

    try:
        patterns = override_patterns if override_patterns else load_regex_library(tenant_id, category)
        # Aplicar patterns
        extracted = apply_patterns(text, patterns)

        # Optionally: aplicar validação semântica com Comprehend (se habilitado)
        if COMPREHEND and extracted:
            # Exemplo simples: checar se o campo extraído é reconhecidamente texto "PERSON" ou "DATE" com Comprehend (opcional)
            # Implementação leve para não consumir tokens desnecessários
            try:
                sample_values = [e["value"] for e in extracted if isinstance(e.get("value"), str)]
                if sample_values:
                    # Comprehend batch detect -> linguagem automática
                    resp = COMPREHEND.detect_dominant_language(Text=sample_values[0])
                    logger.debug("Comprehend language detect: %s", resp)
                    # Nota: expandir conforme necessidade
            except Exception:
                logger.exception("Erro ao chamar Comprehend (ignorado)")

        # Persistir resultados
        input_meta = {
            "OriginalEvent": {k: event[k] for k in event if k in ("RecordID", "TenantID", "Category")},
            "ProcessingTimeMs": int((time.time() - start_time) * 1000)
        }
        persist_output(record_id, tenant_id, category, input_meta, extracted)

        logger.info("TOOL_Regex_Parser completed for RecordID=%s. Extracted=%d", record_id, len(extracted))
        return {
            "status": "ok",
            "record_id": record_id,
            "tenant_id": tenant_id,
            "category": category,
            "extracted_count": len(extracted),
            "extracted": extracted  # cuidado: payload pode ser grande — Step Functions pode truncar logs; ajustar conforme necessidade
        }

    except Exception as e:
        logger.exception("Erro geral no TOOL_Regex_Parser: %s", e)
        # Persistir falha com flag
        persist_output(record_id, tenant_id, category, {"error": str(e)}, [])
        return {"status": "error", "message": str(e), "record_id": record_id}


# -----------------------------
# Module test (local)
# -----------------------------
if __name__ == "__main__":
    # Exemplo de teste local rápido
    sample_event = {
        "RecordID": "test-0001",
        "TenantID": "TJ-SP",
        "Category": "Judicial",
        "TextExtracted": "Processo nº 12345/2025 – Vara Cível – Autor: João Silva – Réu: Banco X."
    }
    out = lambda_handler(sample_event)
    print(json.dumps(out, ensure_ascii=False, indent=2))
def send_to_dlq(payload: Dict[str, Any], error_message: str, simulation_cause: Optional[str] = None):
    """Envia mensagem para DLQ SQS em caso de falha após retries."""
    if not SEI_DLQ_SQS_URL:
        logger.warning("SEI_DLQ_SQS_URL não configurada; pulando envio para DLQ.")
        return
    payload = payload.copy()
    payload["ErrorMessage"] = error_message
    if simulation_cause:
        payload["SimulationCause"] = simulation_cause       
    sqs = boto3.client("sqs", region_name=AWS_REGION)
    sqs.send_message(QueueUrl=SEI_DLQ_SQS_URL, MessageBody=json.dumps(payload)) 
    logger.info("Mensagem enviada para DLQ SQS: %s", SEI_DLQ_SQS_URL)
    if not SEI_DLQ_SQS_URL:
        logger.warning("SEI_DLQ_SQS_URL não configurada; pulando envio para DLQ.")  

def send_to_dlq(payload: Dict[str, Any], error_message: str, simulation_cause: Optional[str] = None):
    """Envia mensagem para DLQ SQS em caso de falha após retries."""
    if not SEI_DLQ_SQS_URL:
        logger.warning("SEI_DLQ_SQS_URL não configurada; pulando envio para DLQ.")
        return
    payload = payload.copy()
    payload["ErrorMessage"] = error_message
    if simulation_cause:
        payload["SimulationCause"] = simulation_cause       
        