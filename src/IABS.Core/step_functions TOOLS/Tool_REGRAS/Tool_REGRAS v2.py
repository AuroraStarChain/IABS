#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Tool_REGRAS_v2.py
Versão aprimorada para IABS Multitenant SaaS
- Multi-tenant (TenantID, CaseID, ProcessType)
- Funções: validate_input, audit_log, apply_rules_contextual
- Integração nativa com parâmetros '2STE' (Event 2STE)
- Persistência em DynamoDB e opcional S3
- Seguro para execução em AWS Lambda (Python 3.9+)
Autor: Gerado por ChatGPT (adapte conforme necessário)
"""

import os
import json
import logging
import time
import re
import decimal
from typing import Any, Dict, List, Optional, Tuple
import boto3
from botocore.exceptions import ClientError
import ast

# -----------------------------
# Configuração e clientes AWS
# -----------------------------
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
logger = logging.getLogger("Tool_REGRAS_v2")
logger.setLevel(LOG_LEVEL)

DDB = boto3.resource("dynamodb")
S3 = boto3.client("s3")

# Tabelas / buckets configuráveis via env
RULES_TABLE = os.getenv("RULES_TABLE", "RulesLibrary")        # regras por TenantID+ProcessType
OUTPUT_TABLE = os.getenv("OUTPUT_TABLE", "RulesOutput")      # resultado pós-regras
AUDIT_TABLE = os.getenv("AUDIT_TABLE", "RulesAudit")         # logs de auditoria
OUTPUT_S3_BUCKET = os.getenv("OUTPUT_S3_BUCKET", "")         # opcional

# Limites / heurísticas
MAX_RULES_TO_APPLY = int(os.getenv("MAX_RULES_TO_APPLY", "200"))
MAX_OPERATION_TIME_MS = int(os.getenv("MAX_OPERATION_TIME_MS", "15000"))

# -----------------------------
# Utilitários
# -----------------------------
def safe_json(obj: Any) -> Any:
    """Converte Decimal para int/float para JSON serializable (DynamoDB compat)."""
    if isinstance(obj, decimal.Decimal):
        if obj % 1 == 0:
            return int(obj)
        return float(obj)
    if isinstance(obj, dict):
        return {k: safe_json(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [safe_json(v) for v in obj]
    return obj

def now_ts() -> int:
    return int(time.time())

# -----------------------------
# Validação de entrada
# -----------------------------
def validate_input(event: Dict[str, Any]) -> Tuple[bool, Optional[str]]:
    """
    Valida os campos necessários do evento 2STE.
    Espera, no mínimo:
      - RecordID (ou CaseID)
      - TenantID
      - ProcessType (Judicial|Administrativo|Tributario)
      - TextExtracted (texto para regras)
    Retorna (ok, mensagem_de_erro_ou_None)
    """
    record_id = event.get("RecordID") or event.get("CaseID") or event.get("record_id")
    tenant_id = event.get("TenantID") or event.get("tenant_id")
    process_type = event.get("ProcessType") or event.get("Category") or event.get("category")
    text = event.get("TextExtracted") or event.get("text")

    if not record_id:
        return False, "RecordID / CaseID é obrigatório"
    if not tenant_id:
        return False, "TenantID é obrigatório"
    if not process_type:
        return False, "ProcessType / Category é obrigatório"
    if not text:
        return False, "TextExtracted (texto) é obrigatório"

    return True, None

# -----------------------------
# Auditoria
# -----------------------------
def audit_log(record_id: str, tenant_id: str, case_id: Optional[str], process_type: str,
              action: str, status: str, meta: Dict[str, Any]) -> None:
    """
    Grava um registro de auditoria na tabela AUDIT_TABLE.
    Estrutura:
      PK: RecordID
      TenantID, CaseID, ProcessType, Timestamp, Action, Status, Meta
    """
    item = {
        "RecordID": record_id,
        "TenantID": tenant_id,
        "CaseID": case_id or "NA",
        "ProcessType": process_type,
        "Timestamp": now_ts(),
        "Action": action,
        "Status": status,
        "Meta": meta
    }
    try:
        if AUDIT_TABLE:
            table = DDB.Table(AUDIT_TABLE)
            table.put_item(Item=safe_json(item))
            logger.debug("Audit salvo: %s %s", record_id, action)
    except ClientError as e:
        logger.exception("Falha ao gravar audit_log: %s", e)

# -----------------------------
# Carregar regras (multi-tenant)
# -----------------------------
def load_rules(tenant_id: str, process_type: str) -> List[Dict[str, Any]]:
    """
    Carrega regras do RULES_TABLE para TenantID + ProcessType.
    Schema sugerido por item:
    {
      "TenantID": "TJ-SP",
      "ProcessType": "Judicial",
      "Rules": [
         {
           "RuleID": "r-001",
           "Priority": 10,
           "Type": "regex" | "condition",
           "Field": "ProcessoNumero",
           "Pattern": "Processo\\s+n[oº]?:?\\s*(\\d+\\/\\d+)",
           "Condition": "len(value)>0 and int(value.split('/')[0])>1000",  # expression segura
           "OutputField": "ProcessoNumero",
           "Active": true
         }, ...
      ]
    }
    """
    if not RULES_TABLE:
        logger.warning("RULES_TABLE não configurada. Nenhuma regra carregada.")
        return []

    table = DDB.Table(RULES_TABLE)
    try:
        resp = table.get_item(Key={"TenantID": tenant_id, "ProcessType": process_type})
        if "Item" in resp:
            rules = resp["Item"].get("Rules", [])
            # ordenar por Priority se presente
            rules_sorted = sorted([r for r in rules if r.get("Active", True)], key=lambda x: x.get("Priority", 100))
            logger.debug("Carregadas %d regras para %s/%s", len(rules_sorted), tenant_id, process_type)
            return rules_sorted
    except ClientError as e:
        logger.exception("Erro ao acessar RULES_TABLE: %s", e)
    return []

# -----------------------------
# Safe expression evaluator (AST-limited)
# -----------------------------
ALLOWED_AST_NODES = {
    ast.Expression, ast.BoolOp, ast.BinOp, ast.UnaryOp, ast.Compare,
    ast.Name, ast.Load, ast.Constant, ast.List, ast.Tuple, ast.Dict,
    ast.Subscript, ast.Index, ast.Attribute, ast.Call
}
# Permitimos chamadas seguras a funções concretas (len, int, float, str, re_match)
SAFE_GLOBALS = {
    "len": len,
    "int": int,
    "float": float,
    "str": str,
    "re_search": lambda pat, text: True if re.search(pat, text) else False,
    "re_findall": lambda pat, text: re.findall(pat, text),
}

def safe_eval(expr: str, local_vars: Dict[str, Any]) -> Any:
    """
    Avalia expressões limitadas usando AST para prevenir execução arbitrária.
    Permite chamadas a funções em SAFE_GLOBALS e operações simples.
    """
    try:
        parsed = ast.parse(expr, mode="eval")
    except SyntaxError as e:
        raise ValueError(f"Invalid expression syntax: {e}")

    # Recursively validate nodes
    for node in ast.walk(parsed):
        if not isinstance(node, tuple(ALLOWED_AST_NODES)):
            raise ValueError(f"Uso de AST não permitido: {type(node).__name__}")

        # Evitar chamadas perigosas por atributo (ex: __globals__)
        if isinstance(node, ast.Attribute):
            attr_name = getattr(node, "attr", "")
            if attr_name.startswith("__"):
                raise ValueError("Acesso a atributos privados proibido")

    compiled = compile(parsed, filename="<safe_expr>", mode="eval")
    return eval(compiled, SAFE_GLOBALS, local_vars)

# -----------------------------
# Aplicar regras contextuais
# -----------------------------
def apply_rules_contextual(text: str, rules: List[Dict[str, Any]], context: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    Para cada regra:
      - se Type == 'regex' -> aplica regex e registra matches
      - se Type == 'condition' -> avalia condição (safe_eval) usando contexto
    Retorna lista de resultados: [{RuleID, OutputField, Value, Meta}, ...]
    """
    results: List[Dict[str, Any]] = []
    total = 0
    start = time.time()

    for rule in rules:
        if total >= MAX_RULES_TO_APPLY:
            logger.warning("Limite de regras aplicadas atingido")
            break

        rule_id = rule.get("RuleID") or rule.get("id") or "unknown"
        rtype = rule.get("Type", "regex").lower()
        try:
            if rtype == "regex":
                pattern = rule.get("Pattern")
                if not pattern:
                    continue
                try:
                    compiled = re.compile(pattern, flags=re.IGNORECASE)
                except re.error as e:
                    logger.warning("Regex inválido na regra %s: %s", rule_id, e)
                    continue

                matches = list(compiled.finditer(text))
                if not matches:
                    # Optionally can record a "no match" result
                    continue

                for m in matches:
                    value = m.group(1) if m.lastindex and m.lastindex >= 1 else m.group(0)
                    result = {
                        "RuleID": rule_id,
                        "OutputField": rule.get("OutputField", rule.get("Field", "UNKNOWN")),
                        "Value": value.strip() if isinstance(value, str) else value,
                        "Meta": {
                            "start": m.start(),
                            "end": m.end(),
                            "pattern": pattern,
                            "priority": rule.get("Priority")
                        }
                    }
                    results.append(result)
                    total += 1
                    if total >= MAX_RULES_TO_APPLY:
                        break

            elif rtype == "condition":
                expr = rule.get("Condition")
                # preparar contexto local para avaliação
                local_vars = {"text": text, **context}
                # permitir também 'matches' preenchido com saída até aqui
                local_vars["matches"] = [r["Value"] for r in results]
                if not expr:
                    continue
                # safe_eval pode lançar ValueError
                cond = safe_eval(expr, local_vars)
                if cond:
                    # produzir um Value via 'OutputValue' se existir, ou marcar como True
                    out_val = rule.get("OutputValue", True)
                    results.append({
                        "RuleID": rule_id,
                        "OutputField": rule.get("OutputField", rule.get("Field", "COND_RESULT")),
                        "Value": out_val,
                        "Meta": {"condition": expr, "priority": rule.get("Priority")}
                    })
                    total += 1
            else:
                logger.debug("Tipo de regra desconhecido (%s) para rule %s", rtype, rule_id)
        except Exception as e:
            logger.exception("Erro aplicando regra %s: %s", rule_id, e)
            # registrar erro no audit (não interromper)
            audit_log(context.get("RecordID", "NA"), context.get("TenantID", "NA"),
                      context.get("CaseID"), context.get("ProcessType"), f"rule:{rule_id}", "error",
                      {"error": str(e)})

        # Limite de tempo (heurístico)
        if (time.time() - start) * 1000 > MAX_OPERATION_TIME_MS:
            logger.warning("Tempo máximo de operação atingido; interrompendo aplicação de regras")
            break

    logger.info("Regras aplicadas: %d resultados", len(results))
    return results

# -----------------------------
# Persistir saída
# -----------------------------
def persist_results(record_id: str, tenant_id: str, case_id: Optional[str], process_type: str,
                    input_meta: Dict[str, Any], results: List[Dict[str, Any]]) -> None:
    """
    Persiste resultados no OUTPUT_TABLE e opcionalmente em S3.
    """
    item = {
        "RecordID": record_id,
        "TenantID": tenant_id,
        "CaseID": case_id or "NA",
        "ProcessType": process_type,
        "Timestamp": now_ts(),
        "InputMeta": input_meta,
        "Results": results
    }
    try:
        if OUTPUT_TABLE:
            table = DDB.Table(OUTPUT_TABLE)
            table.put_item(Item=safe_json(item))
            logger.debug("Resultados persistidos em OUTPUT_TABLE para %s", record_id)
    except ClientError as e:
        logger.exception("Erro gravando OUTPUT_TABLE: %s", e)

    # opcional S3
    if OUTPUT_S3_BUCKET:
        s3_key = f"regras/{tenant_id}/{process_type}/{record_id}.json"
        try:
            S3.put_object(Bucket=OUTPUT_S3_BUCKET, Key=s3_key, Body=json.dumps(item, default=str).encode("utf-8"))
            logger.debug("Resultados gravados em S3 s3://%s/%s", OUTPUT_S3_BUCKET, s3_key)
        except ClientError as e:
            logger.exception("Erro gravando S3: %s", e)

# -----------------------------
# Lambda handler
# -----------------------------
def lambda_handler(event: Dict[str, Any], context=None) -> Dict[str, Any]:
    """
    Entrada esperada (compatível com parâmetros 2STE):
    {
      "RecordID": "uuid",
      "TenantID": "string",
      "CaseID": "string",               # opcional, identificador do caso/processo
      "ProcessType": "Judicial|Administrativo|Tributario",
      "TextExtracted": "texto a ser analisado",
      "ExtraParams": {...}              # quaisquer parâmetros adicionais do event 2STE
    }
    """
    invoked_at = now_ts()
    logger.info("Tool_REGRAS_v2 invoked")

    # Validação de entrada
    ok, err = validate_input(event)
    if not ok:
        logger.error("Validação de input falhou: %s", err)
        # audit + retorno
        audit_log(event.get("RecordID", "NA"), event.get("TenantID", "NA"), event.get("CaseID"),
                  event.get("ProcessType", "NA"), "validate_input", "failed", {"error": err})
        return {"status": "error", "message": err}

    # Normalizar campos
    record_id = event.get("RecordID") or event.get("CaseID")
    tenant_id = event.get("TenantID")
    case_id = event.get("CaseID")
    process_type = event.get("ProcessType")
    text = event.get("TextExtracted")
    extra = event.get("ExtraParams", {})

    # Audit: início
    audit_log(record_id, tenant_id, case_id, process_type, "start_processing", "ok", {"invoked_at": invoked_at})

    # Carregar regras multi-tenant
    rules = load_rules(tenant_id, process_type)
    if not rules:
        # Audit: sem regras
        audit_log(record_id, tenant_id, case_id, process_type, "load_rules", "no_rules", {"count": 0})
        # Persistir vazio e retornar
        persist_results(record_id, tenant_id, case_id, process_type, {"note": "no_rules"}, [])
        return {"status": "ok", "record_id": record_id, "applied_rules": 0, "results": []}

    # Preparar contexto para regras
    context_vars = {
        "TenantID": tenant_id,
        "CaseID": case_id,
        "RecordID": record_id,
        "ProcessType": process_type,
        "ExtraParams": extra
    }

    # Aplicar regras
    results = apply_rules_contextual(text, rules, context_vars)

    # Persistir resultados
    input_meta = {
        "OriginalEvent": {k: event.get(k) for k in ("RecordID", "TenantID", "CaseID", "ProcessType")},
        "ProcessingTimeMs": int((now_ts() - invoked_at) * 1000),
        "RulesAppliedCount": len(results)
    }
    persist_results(record_id, tenant_id, case_id, process_type, input_meta, results)

    # Audit final
    audit_log(record_id, tenant_id, case_id, process_type, "end_processing", "ok", {"result_count": len(results)})

    # Retorno (compacto)
    return {
        "status": "ok",
        "record_id": record_id,
        "tenant_id": tenant_id,
        "process_type": process_type,
        "applied_results": len(results),
        "results_preview": results[:50]  # cuidado: StepFunctions pode ter limite de payload
    }


# -----------------------------
# Test local
# -----------------------------
if __name__ == "__main__":
    sample_event = {
        "RecordID": "test-2025-0001",
        "TenantID": "TJ-SP",
        "CaseID": "CASE-2025-55",
        "ProcessType": "Judicial",
        "TextExtracted": "Processo nº 12345/2025 – Vara Cível – Autor: João Silva – Réu: Banco X. Valor: R$ 10.000,00",
        "ExtraParams": {"source": "OCR_v1"}
    }

    # Exemplo: injetar uma regra no DynamoDB manualmente ou simular regras aqui
    # Para teste local, vamos criar regras inline
    test_rules = [
        {"RuleID": "r-proc", "Priority": 10, "Type": "regex", "Pattern": r"Processo\s*(?:n[oºº]?:?)\s*([0-9]{1,9}\/[0-9]{4})", "OutputField": "ProcessoNumero", "Active": True},
        {"RuleID": "r-autor", "Priority": 20, "Type": "regex", "Pattern": r"Autor[:\s]*([A-Za-zÀ-ÿ\.\s]+)", "OutputField": "Autor", "Active": True},
        {"RuleID": "r-valor", "Priority": 30, "Type": "regex", "Pattern": r"Valor[:\s]*R\$?\s*([\d\.\,]+)", "OutputField": "Valor", "Active": True},
        {"RuleID": "r-high_value", "Priority": 40, "Type": "condition", "Condition": "len(matches)>0 and float(matches[-1].replace('.','').replace(',','.'))>5000", "OutputField": "HighValueFlag", "OutputValue": "TRUE", "Active": True}
    ]

    # Simular apply_rules_contextual diretamente
    out = apply_rules_contextual(sample_event["TextExtracted"], test_rules, {
        "TenantID": sample_event["TenantID"],
        "CaseID": sample_event["CaseID"],
        "RecordID": sample_event["RecordID"],
        "ProcessType": sample_event["ProcessType"]
    })

    print(json.dumps(out, ensure_ascii=False, indent=2))
