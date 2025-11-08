#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_Cost_HR.py
=========================================
Módulo do IABS Multitenant SaaS para cálculo e registro
de custos humanos (salário/valor hora) de colaboradores
envolvidos em projetos ou processos do IABS.
-----------------------------------------
Integrações AWS:
  - DynamoDB (armazenamento dos custos)
  - SNS (publicação de eventos de custo)
  - IAM Identity Center / API de RH (consulta de dados)
Compatível com: TOOL_CostAggregator.py
"""

import boto3
import json
import os
import decimal
import hashlib
import datetime
from botocore.exceptions import ClientError

# =========================
# Configuração inicial
# =========================
dynamodb = boto3.resource("dynamodb")
sns = boto3.client("sns")

# Nome da tabela de custos humanos
COST_TABLE = os.getenv("COST_TABLE", "IABS_Cost_HR")

# Tópico SNS para eventos de custo
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "arn:aws:sns:sa-east-1:123456789012:CostEventTopic")

# =========================
# Função principal Lambda
# =========================
def lambda_handler(event, context):
    """
    Função principal chamada pelo Step Function INTEGRATION_EXTERNA ou TOOLS.
    Realiza:
      1. Validação de parâmetros
      2. Busca dados de salário / valor-hora
      3. Cálculo do custo
      4. Registro no DynamoDB
      5. Publicação no SNS
      6. Retorno de dados agregados compatíveis com TOOL_CostAggregator.py
    """
    try:
        # 1️⃣ Valida os parâmetros de entrada
        validate_input(event)

        tenant_id = event["TenantID"]
        user_id = event["UserID"]
        project_id = event["ProjectID"]
        hours_worked = float(event.get("HoursWorked", 0))
        rate_type = event.get("RateType", "hourly")
        case_id = event.get("CaseID", "N/A")
        date_str = event.get("Date", datetime.date.today().isoformat())

        # 2️⃣ Busca dados do colaborador
        user_rate = fetch_user_rate(user_id, tenant_id)

        # 3️⃣ Calcula custo
        cost_value = calculate_cost(user_rate, hours_worked, rate_type)

        # 4️⃣ Cria registro consolidado
        record = {
            "TenantID": tenant_id,
            "UserID": user_id,
            "CaseID": case_id,
            "ProjectID": project_id,
            "Date": date_str,
            "Category": "CUSTO_HUMANO",
            "Value": round(cost_value, 2),
            "Currency": "BRL",
            "AuditHash": generate_audit_log(event, cost_value),
            "Status": "OK"
        }

        # 5️⃣ Armazena registro no DynamoDB
        store_cost_record(record)

        # 6️⃣ Publica evento no SNS
        notify_cost_event(record)

        # 7️⃣ Retorna saída compatível com TOOL_CostAggregator.py
        return return_output(record)

    except Exception as e:
        print(f"[ERRO] TOOL_Cost_HR falhou: {e}")
        return {
            "Status": "ERRO",
            "Mensagem": str(e),
            "TenantID": event.get("TenantID", "N/A"),
            "UserID": event.get("UserID", "N/A"),
        }

# =========================
# Validação de entrada
# =========================
def validate_input(data):
    """Verifica se parâmetros obrigatórios estão presentes."""
    required = ["TenantID", "UserID", "ProjectID", "HoursWorked"]
    for r in required:
        if r not in data or data[r] in [None, ""]:
            raise ValueError(f"Campo obrigatório ausente: {r}")

# =========================
# Busca dados do colaborador
# =========================
def fetch_user_rate(user_id, tenant_id):
    """
    Consulta salário ou valor hora do colaborador.
    Caso a API de RH não esteja integrada, usa dados mock.
    """
    try:
        # 🔹 Aqui poderia chamar API externa de RH (ex: Workday, SAP, etc.)
        # Exemplo fictício:
        # response = requests.get(f"https://api.rh.iabs.gov.br/{tenant_id}/users/{user_id}")
        # return response.json()

        # 🔸 MOCK (fallback)
        mock_db = {
            "USR-101": {"hourly_rate": 52.0, "contract_type": "CLT"},
            "USR-102": {"hourly_rate": 80.0, "contract_type": "PJ"},
            "USR-103": {"hourly_rate": 45.0, "contract_type": "TERCEIRO"}
        }
        return mock_db.get(user_id, {"hourly_rate": 50.0, "contract_type": "CLT"})

    except Exception as e:
        print(f"[AVISO] Falha ao buscar taxa do usuário, usando fallback: {e}")
        return {"hourly_rate": 50.0, "contract_type": "CLT"}

# =========================
# Cálculo do custo
# =========================
def calculate_cost(user_rate, hours_worked, rate_type):
    """
    Calcula o custo baseado em tipo de contrato e horas trabalhadas.
    - CLT: aplica encargos médios de 40%
    - PJ: custo direto
    - Terceiro: aplica margem de 20%
    """
    base_rate = user_rate.get("hourly_rate", 50.0)
    tipo = user_rate.get("contract_type", "CLT")

    if tipo == "CLT":
        return base_rate * hours_worked * 1.4
    elif tipo == "PJ":
        return base_rate * hours_worked
    elif tipo == "TERCEIRO":
        return base_rate * hours_worked * 1.2
    else:
        return base_rate * hours_worked

# =========================
# Armazenamento em DynamoDB
# =========================
def store_cost_record(record):
    """Grava o registro de custo na tabela DynamoDB."""
    table = dynamodb.Table(COST_TABLE)
    record["Timestamp"] = datetime.datetime.utcnow().isoformat()
    table.put_item(Item=json.loads(json.dumps(record), parse_float=decimal.Decimal))
    print(f"[INFO] Registro de custo armazenado: {record['UserID']} -> {record['Value']}")

# =========================
# Geração de log de auditoria
# =========================
def generate_audit_log(event, value):
    """
    Gera um hash SHA256 combinando dados de entrada e resultado.
    Garante rastreabilidade e integridade contábil.
    """
    raw = json.dumps(event, sort_keys=True) + str(value)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()

# =========================
# Publicação de evento SNS
# =========================
def notify_cost_event(record):
    """Publica evento de custo humano no tópico SNS."""
    try:
        sns.publish(
            TopicArn=SNS_TOPIC_ARN,
            Message=json.dumps(record, ensure_ascii=False),
            Subject="IABS-CostEvent-HR"
        )
        print(f"[SNS] Evento publicado para {record['UserID']}")
    except ClientError as e:
        print(f"[AVISO] Falha ao publicar evento SNS: {e}")

# =========================
# Retorno final padronizado
# =========================
def return_output(record):
    """
    Retorna dados no formato compatível com TOOL_CostAggregator.py
    """
    return {
        "TenantID": record["TenantID"],
        "CaseID": record["CaseID"],
        "Category": "CUSTO_HUMANO",
        "Value": record["Value"],
        "Currency": "BRL",
        "UserID": record["UserID"],
        "ProjectID": record["ProjectID"],
        "Date": record["Date"],
        "AuditHash": record["AuditHash"],
        "Status": "OK"
    }
