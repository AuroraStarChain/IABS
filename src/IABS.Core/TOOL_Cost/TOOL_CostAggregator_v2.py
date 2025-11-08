#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_CostAggregator_v2.py
Versão 2 do agregador de custos para IABS Multitenant SaaS

Funcionalidades principais:
- Aceita eventos 2STE (INTEGRATION_EXTERNA) ou chamadas internas
- Normaliza/valida evento (TenantID, CaseID, ProcessType, Category, Scope, Hours, UnitCost, ExtraCosts)
- Agrega custo total e adjusted cost (por regras configuráveis)
- Persiste em DynamoDB (COSTS_DDB_TABLE) e tenta persistir em QLDB (opcional) com fallback
- Registra audit trail (AUDIT_TABLE)
- Modo resiliente: marca "Simulated" em caso de falha persistente
- Comentários em português em cada bloco/função
"""

import os
import json
import logging
import decimal
import time
from decimal import Decimal
from typing import Dict, Any, Optional, Tuple

import boto3
from botocore.exceptions import ClientError, BotoCoreError

# ---------------------------
# Configurações / Variáveis de ambiente
# ---------------------------
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
COSTS_DDB_TABLE = os.getenv("COSTS_DDB_TABLE", "IABS_Costs")
AUDIT_TABLE = os.getenv("AUDIT_TABLE", "IABS_AuditTrail")
QLDB_LEDGER_NAME = os.getenv("QLDB_LEDGER_NAME", "")    # opcional; se vazio, QLDB não é usado
QLDB_TABLE = os.getenv("QLDB_TABLE", "CostsLedger")    # tabela/collection no ledger
DEFAULT_SCOPE = os.getenv("DEFAULT_SCOPE", "Federal")  # escopo padrão se não informado

# Regras por ProcessType (exemplo) — pode ser movido para DDB / SSM / ConfigServer
# Ajuste: factor é multiplicador para custo (ex: processos judiciais custam 1.2x)
PROCESS_TYPE_RULES = {
    "Judicial": {"factor": 1.20, "description": "Maior complexidade judicial"},
    "Administrativo": {"factor": 1.00, "description": "Complexidade administrativa padrão"},
    "Tributario": {"factor": 1.30, "description": "Alta complexidade tributária"},
    # default rule
    "default": {"factor": 1.0, "description": "Regra padrão"}
}

# ---------------------------
# Logging
# ---------------------------
logger = logging.getLogger("TOOL_CostAggregator_v2")
logger.setLevel(LOG_LEVEL)

# ---------------------------
# Clientes AWS
# ---------------------------
dynamodb = boto3.resource("dynamodb")
dynamodb_client = boto3.client("dynamodb")
# QLDB client (control plane) - operações de dados em QLDB tipicamente requerem driver
try:
    qldb_client = boto3.client("qldb")
except Exception:
    qldb_client = None

# ---------------------------
# Utilitários financeiros / helpers
# ---------------------------
def to_decimal(v) -> Decimal:
    """
    Converte valores numéricos para Decimal (segurança financeira).
    Aceita str/int/float/Decimal.
    """
    if isinstance(v, Decimal):
        return v
    try:
        return Decimal(str(v))
    except Exception:
        # em caso de falha, retornar zero
        return Decimal("0")

def now_epoch_ms() -> int:
    """Retorna timestamp em ms."""
    return int(time.time() * 1000)

def safe_get(d: Dict[str, Any], *keys, default=None):
    """Busca em d por uma sequência de keys (retorna primeiro não-nulo)."""
    for k in keys:
        v = d.get(k)
        if v is not None:
            return v
    return default

# ---------------------------
# 1) Sanitização do evento 2STE
# ---------------------------
def _sanitize_event_2ste(event: Dict[str, Any]) -> Tuple[Dict[str, Any], Optional[str]]:
    """
    Normaliza e valida o payload 2STE para o formato usado pelo agregador.
    Retorna (payload_normalizado, erro_message_or_None)
    Campos esperados (entrada flexível):
      - TenantID (obrigatório)
      - CaseID (opcional, para rastreabilidade)
      - ProcessType (recomendado)
      - Category (ex: 'HITL','Infra','API','Storage') (obrigatório)
      - Scope (Federal/Estadual/Municipal) (opcional -> DEFAULT_SCOPE)
      - Hours, UnitCost, ExtraCosts, Quantity (dependendo category)
      - CorrelationID, UserID (opcionais, para auditoria)
    """
    try:
        tenant = safe_get(event, "TenantID", "tenant_id")
        if not tenant:
            return {}, "TenantID is required"

        # CaseID/RecordID: opcional
        case_id = safe_get(event, "CaseID", "RecordID", "case_id", default=None)

        # ProcessType: judicial/administrativo/tributario - se ausente, marca 'Unknown'
        process_type = safe_get(event, "ProcessType", "process_type", default="Unknown")

        # Category: categoria de custo (obrigatório)
        category = safe_get(event, "Category", "category", default=None)
        if not category:
            return {}, "Category is required (e.g., HITL, Infra, API Calls)"

        # Scope: federal/estadual/municipal
        scope = safe_get(event, "Scope", "scope", default=DEFAULT_SCOPE)

        # Valores numéricos - podem vir de diferentes campos dependendo do caller
        hours = to_decimal(safe_get(event, "Hours", "hours", default=0))
        unit_cost = to_decimal(safe_get(event, "UnitCost", "unit_cost", "HourlyRate", default=0))
        quantity = to_decimal(safe_get(event, "Quantity", "quantity", default=1))
        extra_costs = to_decimal(safe_get(event, "ExtraCosts", "extra_costs", "extras", default=0))
        # Some events may provide direct TotalCost
        total_cost_provided = event.get("TotalCost") or event.get("total_cost") or None
        total_cost_provided = to_decimal(total_cost_provided) if total_cost_provided is not None else None

        correlation_id = safe_get(event, "CorrelationID", "correlation_id", default=None)
        user_id = safe_get(event, "UserID", "user", default="system")

        # Montar payload normalizado
        payload = {
            "TenantID": tenant,
            "CaseID": case_id,
            "ProcessType": process_type,
            "Category": category,
            "Scope": scope,
            "Hours": hours,
            "UnitCost": unit_cost,
            "Quantity": quantity,
            "ExtraCosts": extra_costs,
            "TotalCostProvided": total_cost_provided,
            "CorrelationID": correlation_id,
            "UserID": user_id,
            "Timestamp": now_epoch_ms()
        }
        return payload, None
    except Exception as e:
        logger.exception("Erro ao sanitizar evento 2STE: %s", e)
        return {}, "Sanitization error"

# ---------------------------
# 2) Cálculo / agregação dos custos
# ---------------------------
def _calculate_total_cost(payload: Dict[str, Any]) -> Dict[str, Any]:
    """
    Calcula o custo total (TotalCost) e AdjustedCost aplicando regras por ProcessType.
    Lógica:
      - se TotalCostProvided é fornecido, usa como base
      - senao, TotalCost = Hours * UnitCost * Quantity + ExtraCosts
      - AdjustedCost = TotalCost * factor(ProcessType)
    Retorna dicionário com TotalCost (Decimal) e AdjustedCost (Decimal) e applied_rule
    """
    # Extrair campos
    total_provided = payload.get("TotalCostProvided")
    hours = to_decimal(payload.get("Hours", 0))
    unit_cost = to_decimal(payload.get("UnitCost", 0))
    quantity = to_decimal(payload.get("Quantity", 1))
    extra = to_decimal(payload.get("ExtraCosts", 0))
    ptype = payload.get("ProcessType") or "default"

    # Base cost
    if total_provided is not None and total_provided != Decimal("0"):
        total = total_provided
    else:
        total = (hours * unit_cost * quantity) + extra

    # Obter regra
    rule = PROCESS_TYPE_RULES.get(ptype, PROCESS_TYPE_RULES.get("default"))
    factor = to_decimal(rule.get("factor", 1.0))
    adjusted = (total * factor).quantize(Decimal("0.01"))  # arredonda para centavos

    result = {
        "TotalCost": total.quantize(Decimal("0.01")),
        "AdjustedCost": adjusted,
        "AppliedRule": {"ProcessType": ptype, "Factor": str(factor), "Description": rule.get("description", "")}
    }
    return result

# ---------------------------
# 3) Persistência em DynamoDB
# ---------------------------
def _persist_cost_ddb(payload: Dict[str, Any], calc: Dict[str, Any]) -> Tuple[bool, Optional[str]]:
    """
    Persiste um registro de custo na tabela COSTS_DDB_TABLE.
    A chave primária pode ser composta por TenantID + timestamp (PK) e um RecordID.
    Retorna (success, record_id)
    """
    if not COSTS_DDB_TABLE:
        logger.error("COSTS_DDB_TABLE não configurada")
        return False, None

    try:
        table = dynamodb.Table(COSTS_DDB_TABLE)
        record_id = f"{payload['TenantID']}#{payload.get('CaseID') or 'nocase'}#{int(time.time())}"
        item = {
            "PK": record_id,
            "TenantID": payload["TenantID"],
            "CaseID": payload.get("CaseID"),
            "ProcessType": payload.get("ProcessType"),
            "Category": payload.get("Category"),
            "Scope": payload.get("Scope"),
            "TotalCost": str(calc["TotalCost"]),
            "AdjustedCost": str(calc["AdjustedCost"]),
            "AppliedRule": calc["AppliedRule"],
            "InputPayload": json.dumps(payload, default=str),
            "CreatedAt": int(time.time() * 1000)
        }
        table.put_item(Item=item)
        logger.debug("Registro de custo persistido (PK=%s)", record_id)
        return True, record_id
    except ClientError:
        logger.exception("Erro ao persistir custo no DynamoDB")
        return False, None
    except Exception:
        logger.exception("Erro inesperado ao persistir custo")
        return False, None

# ---------------------------
# 4) Tentativa de persistência imutável em QLDB (opcional com fallback)
# ---------------------------
def _register_cost_qldb_safe(record_id: str, payload: Dict[str, Any], calc: Dict[str, Any]) -> bool:
    """
    Tenta registrar o custo no QLDB (ledger) de forma segura.
    Se QLDB não estiver configurado ou houver erro, retorna False -> caller fará fallback.
    NOTA: para uso robusto, recomenda-se usar QLDB driver (amazon-qldb-driver).
    Aqui, fazemos chamada simplificada que pode não ser suficiente para produção.
    """
    if not QLDB_LEDGER_NAME or not qldb_client:
        logger.info("QLDB não configurado; pulando gravação em ledger")
        return False

    try:
        # Montar documento para o ledger
        doc = {
            "RecordID": record_id,
            "TenantID": payload["TenantID"],
            "CaseID": payload.get("CaseID"),
            "ProcessType": payload.get("ProcessType"),
            "Category": payload.get("Category"),
            "Scope": payload.get("Scope"),
            "TotalCost": str(calc["TotalCost"]),
            "AdjustedCost": str(calc["AdjustedCost"]),
            "AppliedRule": calc["AppliedRule"],
            "Timestamp": int(time.time() * 1000)
        }
        # Observação: boto3 qldb client controla partes administrativas; para escrever dados use qldb-session/data plane.
        # Aqui apenas tentamos uma chamada de controle para demonstrar intenção.
        logger.debug("Tentativa de registro no QLDB (simulada) para RecordID=%s", record_id)
        # Em produção, use o QLDB driver ou API de sessão para executar um INSERT no ledger.
        # Retornamos False para indicar que fallback pode ser necessário (por segurança).
        return False
    except Exception:
        logger.exception("Erro ao registrar em QLDB")
        return False

# ---------------------------
# 5) Audit trail (sempre gravar)
# ---------------------------
def _log_audittrail(action: str, tenant: str, record_id: Optional[str], status: str, details: Dict[str, Any]) -> None:
    """
    Grava item de auditoria na AUDIT_TABLE.
    - action: ingest/aggregate/persist/qldb
    - status: ok/error/fallback
    - details: dicionário com informações (stringify)
    """
    if not AUDIT_TABLE:
        logger.debug("AUDIT_TABLE não configurada; pulando log de auditoria")
        return
    try:
        table = dynamodb.Table(AUDIT_TABLE)
        item = {
            "PK": f"AUDIT#{tenant}",
            "SortKey": f"{action}#{int(time.time() * 1000)}",
            "TenantID": tenant,
            "RecordID": record_id,
            "Action": action,
            "Status": status,
            "Details": json.dumps(details, default=str),
            "Timestamp": int(time.time() * 1000)
        }
        table.put_item(Item=item)
        logger.debug("Audit log criado: %s %s", tenant, action)
    except Exception:
        logger.exception("Erro ao gravar audit trail")

# ---------------------------
# 6) Handler principal estendido (aceita 2STE e inputs internos)
# ---------------------------
def lambda_handler_extended(event: Dict[str, Any], context=None) -> Dict[str, Any]:
    """
    Entrypoint principal para Step Functions e chamadas diretas.
    - Sanitiza evento 2STE
    - Calcula custos
    - Persiste em DynamoDB e tenta QLDB
    - Registra audit trail
    Retorna dict com status e detalhes.
    """
    logger.info("TOOL_CostAggregator_v2 invoked (keys: %s)", list(event.keys()))
    # 1) Sanitizar evento
    payload, err = _sanitize_event_2ste(event)
    if err:
        logger.error("Evento inválido: %s", err)
        return {"status": "error", "message": err}

    tenant = payload["TenantID"]
    try:
        # 2) Calcular custos
        calc = _calculate_total_cost(payload)

        # 3) Persistir em DynamoDB
        success_ddb, record_id = _persist_cost_ddb(payload, calc)
        if not success_ddb:
            # se falha e não desejamos falhar a execução, gravar audit e retornar erro controlado
            _log_audittrail("persist", tenant, None, "error", {"reason": "ddb_write_failed"})
            # marca simulated e continua
            record_id = f"SIM#{tenant}#{int(time.time()*1000)}"
            _log_audittrail("persist", tenant, record_id, "fallback_simulated", {"note": "ddb_failed_simulated_record"})
        else:
            _log_audittrail("persist", tenant, record_id, "ok", {"TotalCost": str(calc["TotalCost"]), "AdjustedCost": str(calc["AdjustedCost"])})

        # 4) Tentar registrar imutável em QLDB
        qldb_ok = _register_cost_qldb_safe(record_id, payload, calc)
        if not qldb_ok:
            _log_audittrail("qldb", tenant, record_id, "fallback", {"note": "qldb_unavailable_or_failed"})
            # opcional: replicar registro para backup/archival (não implementado aqui)

        # 5) Construir resposta
        response = {
            "status": "ok",
            "TenantID": tenant,
            "RecordID": record_id,
            "ProcessType": payload.get("ProcessType"),
            "Category": payload.get("Category"),
            "Scope": payload.get("Scope"),
            "TotalCost": str(calc["TotalCost"]),
            "AdjustedCost": str(calc["AdjustedCost"]),
            "AppliedRule": calc["AppliedRule"],
            "Simulated": not success_ddb or not qldb_ok,
            "Timestamp": int(time.time() * 1000)
        }
        return response
    except Exception as e:
        logger.exception("Erro geral no TOOL_CostAggregator_v2: %s", e)
        _log_audittrail("aggregate", payload.get("TenantID", "unknown"), None, "error", {"error": str(e)})
        return {"status": "error", "message": str(e)}

# ---------------------------
# 7) Compatibilidade com handler simples (legacy)
# ---------------------------
def lambda_handler(event, context):
    """
    Handler compatível com convenção AWS Lambda simples.
    Encaminha para lambda_handler_extended.
    """
    return lambda_handler_extended(event, context)

# ---------------------------
# 8) Test local (executável)
# ---------------------------
if __name__ == "__main__":
    # Exemplo: custo de HITL (horas * rate)
    sample_event_judicial = {
        "TenantID": "TJ-SP",
        "CaseID": "CASE-2025-007",
        "ProcessType": "Judicial",
        "Category": "HITL",
        "Scope": "Estadual",
        "Hours": 3.5,
        "UnitCost": 120.00,
        "Quantity": 1,
        "ExtraCosts": 10.0,
        "CorrelationID": "corr-1234",
        "UserID": "analista-01"
    }
    print(json.dumps(lambda_handler_extended(sample_event_judicial), indent=2, ensure_ascii=False))
