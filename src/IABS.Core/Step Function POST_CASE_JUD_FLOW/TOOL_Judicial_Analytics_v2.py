#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_Judicial_Analytics_v2.py
Análise e Monitoramento de Performance de Modelos de IA no IABS Multitenant SaaS
"""

# Importa bibliotecas necessárias
import os
import json
import time
import logging
import uuid
from datetime import datetime, timedelta
from typing import Dict, Any, List, Tuple, Optional

# Bibliotecas AWS
import boto3
from botocore.exceptions import ClientError
from decimal import Decimal

# -----------------------
# CONFIGURAÇÃO GERAL
# -----------------------

# Nível de log (INFO por padrão)
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")

# Nomes das tabelas e buckets usados
ANALYTICS_FEEDBACK_TABLE = os.getenv("ANALYTICS_FEEDBACK_TABLE", "IABS_Feedbacks")
ANALYTICS_AGG_TABLE = os.getenv("ANALYTICS_AGG_TABLE", "IABS_FeedbackAggregates")
ANALYTICS_AUDIT_TABLE = os.getenv("ANALYTICS_AUDIT_TABLE", "IABS_AnalyticsAudit")
REPORTS_S3_BUCKET = os.getenv("REPORTS_S3_BUCKET", "")

# Parâmetros de thresholds e janelas
RETRAIN_THRESHOLD = float(os.getenv("RETRAIN_THRESHOLD", "0.75"))  # Acurácia mínima
RETRAIN_MIN_COUNT = int(os.getenv("RETRAIN_MIN_COUNT", "5"))        # Mínimo de amostras
STATE_MACHINE_ARN = os.getenv("STATE_MACHINE_ARN", "")              # StepFunctions ARN
FEEDBACK_TRAINER_SNS = os.getenv("FEEDBACK_TRAINER_SNS", "")        # SNS fallback
CLOUDWATCH_NAMESPACE = os.getenv("CLOUDWATCH_NAMESPACE", "IABS/JudicialAnalytics")
DRIFT_PERCENTAGE = float(os.getenv("DRIFT_PERCENTAGE", "0.20"))     # 20% de queda define drift
WINDOW_HOURS = int(os.getenv("WINDOW_HOURS", "168"))                # Janela de 7 dias

# Logger configurado
logger = logging.getLogger("TOOL_Judicial_Analytics_v2")
logger.setLevel(LOG_LEVEL)

# Inicializa clientes boto3
session = boto3.session.Session()
dynamodb = session.resource("dynamodb")
s3 = session.client("s3")
stepfunctions = session.client("stepfunctions")
sns = session.client("sns")
cloudwatch = session.client("cloudwatch")

# -----------------------
# FUNÇÕES AUXILIARES
# -----------------------

def _table(name: str):
    """Retorna o objeto da tabela DynamoDB se configurado."""
    if not name:
        return None
    return dynamodb.Table(name)

def now_iso():
    """Retorna a hora atual em formato ISO UTC."""
    return datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")

def to_decimal(f: float) -> Decimal:
    """Converte float em Decimal (formato exigido pelo DynamoDB)."""
    return Decimal(str(round(float(f), 6)))

# -----------------------
# PARSE DE EVENTOS SNS
# -----------------------

def parse_sns_event(event: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Extrai mensagens JSON de um evento SNS."""
    msgs = []
    for rec in event.get("Records", []):
        sns_rec = rec.get("Sns")
        if not sns_rec:
            continue
        body = sns_rec.get("Message")
        try:
            payload = json.loads(body)  # tenta decodificar JSON
        except Exception:
            payload = {"raw": body}     # se falhar, grava como texto bruto
        msgs.append(payload)
    return msgs

# -----------------------
# PERSISTÊNCIA DE FEEDBACK
# -----------------------

def persist_raw_feedback(feedback: Dict[str, Any]) -> bool:
    """Grava feedback bruto em DynamoDB para histórico."""
    table = _table(ANALYTICS_FEEDBACK_TABLE)
    if not table:
        logger.warning("Tabela de feedbacks não configurada.")
        return False

    # Cria uma chave única para o item
    pk = f"FEEDBACK#{feedback.get('TenantID','UNKNOWN')}#{feedback.get('CaseID', str(uuid.uuid4()))}#{int(time.time())}"

    # Monta o item com campos essenciais
    item = {
        "PK": pk,
        "TenantID": feedback.get("TenantID"),
        "CaseID": feedback.get("CaseID"),
        "ProcessType": feedback.get("ProcessType"),
        "ModelVersion": feedback.get("ModelVersion"),
        "SimilarityScore": to_decimal(feedback.get("SimilarityScore", feedback.get("AccuracyScore", 0.0))),
        "Divergence": feedback.get("Divergence"),
        "Timestamp": feedback.get("Timestamp", now_iso()),
        "Raw": json.dumps(feedback, ensure_ascii=False)
    }

    # Tenta inserir no DynamoDB
    try:
        table.put_item(Item=item)
        logger.debug("Feedback persistido PK=%s", pk)
        return True
    except ClientError as e:
        logger.exception("Erro ao gravar feedback: %s", e)
        return False

# -----------------------
# AGREGAÇÃO DE MÉTRICAS
# -----------------------

def aggregate_metrics(model_key: str, tenant_id: str, process_type: str, window_hours: int = WINDOW_HOURS) -> Dict[str, Any]:
    """Agrega métricas médias por modelo, tenant e tipo de processo."""
    table = _table(ANALYTICS_FEEDBACK_TABLE)
    if not table:
        return {"error": "no_table"}

    # Define janela de tempo (últimos N dias)
    window_start = datetime.utcnow() - timedelta(hours=window_hours)
    window_iso = window_start.strftime("%Y-%m-%dT%H:%M:%SZ")

    try:
        # Recupera todos os feedbacks dessa janela
        response = table.scan(
            FilterExpression="#mv = :mv and TenantID = :tid and ProcessType = :pt and Timestamp >= :ws",
            ExpressionAttributeNames={"#mv": "ModelVersion"},
            ExpressionAttributeValues={":mv": model_key, ":tid": tenant_id, ":pt": process_type, ":ws": window_iso},
            ProjectionExpression="SimilarityScore, Timestamp"
        )
        items = response.get("Items", [])

        # Faz paginação caso haja muitos itens
        while "LastEvaluatedKey" in response:
            response = table.scan(
                FilterExpression="#mv = :mv and TenantID = :tid and ProcessType = :pt and Timestamp >= :ws",
                ExpressionAttributeNames={"#mv": "ModelVersion"},
                ExpressionAttributeValues={":mv": model_key, ":tid": tenant_id, ":pt": process_type, ":ws": window_iso},
                ProjectionExpression="SimilarityScore, Timestamp",
                ExclusiveStartKey=response["LastEvaluatedKey"]
            )
            items.extend(response.get("Items", []))

        # Calcula métricas agregadas
        scores = [float(x.get("SimilarityScore", 0)) for x in items]
        count = len(scores)
        if count == 0:
            return {"ModelVersion": model_key, "TenantID": tenant_id, "ProcessType": process_type,
                    "Count": 0, "AvgScore": None, "MinScore": None, "MaxScore": None,
                    "WindowStart": window_iso, "WindowEnd": now_iso()}

        avg = sum(scores) / count
        return {"ModelVersion": model_key, "TenantID": tenant_id, "ProcessType": process_type,
                "Count": count, "AvgScore": round(avg, 4),
                "MinScore": round(min(scores), 4), "MaxScore": round(max(scores), 4),
                "WindowStart": window_iso, "WindowEnd": now_iso()}

    except ClientError as e:
        logger.exception("Falha na agregação: %s", e)
        return {"error": str(e)}

# -----------------------
# DETECÇÃO DE DRIFT
# -----------------------

def detect_performance_drift(current_avg: float, historical_avg: float, drift_pct: float = DRIFT_PERCENTAGE) -> bool:
    """Detecta se houve queda de performance maior que drift_pct."""
    if historical_avg is None or historical_avg <= 0:
        return False
    threshold = historical_avg * (1.0 - drift_pct)
    return current_avg < threshold

# -----------------------
# DISPARO DE RETREINAMENTO
# -----------------------

def trigger_retrain(payload: Dict[str, Any]) -> Tuple[bool, str]:
    """Dispara reprocessamento do modelo via StepFunctions ou SNS."""
    if STATE_MACHINE_ARN:
        try:
            name = f"iabs-retrain-{payload.get('ModelVersion','model')}-{int(time.time())}"
            resp = stepfunctions.start_execution(
                stateMachineArn=STATE_MACHINE_ARN,
                name=name[:80],
                input=json.dumps(payload, default=str)
            )
            exec_arn = resp.get("executionArn")
            logger.info("StepFunctions iniciado: %s", exec_arn)
            return True, exec_arn
        except ClientError as e:
            logger.exception("Erro StepFunctions: %s", e)

    # fallback via SNS
    if FEEDBACK_TRAINER_SNS:
        try:
            resp = sns.publish(
                TopicArn=FEEDBACK_TRAINER_SNS,
                Message=json.dumps(payload, ensure_ascii=False),
                Subject=f"IABS Retrain {payload.get('ModelVersion')}"
            )
            msg_id = resp.get("MessageId")
            logger.info("Solicitação de retrain publicada no SNS %s", msg_id)
            return True, msg_id
        except ClientError as e:
            logger.exception("Erro SNS: %s", e)
            return False, str(e)

    logger.warning("Nenhum método de retrain configurado.")
    return False, "no_trigger_configured"

# -----------------------
# GERAÇÃO DE RELATÓRIO
# -----------------------

def generate_report(agg_list: List[Dict[str, Any]], s3_bucket: str = REPORTS_S3_BUCKET) -> Tuple[bool, Optional[str]]:
    """Gera relatório JSON com estatísticas agregadas e salva em S3."""
    if not s3_bucket:
        logger.warning("Bucket S3 não configurado.")
        return False, None

    key = f"analytics/reports/judicial_report_{int(time.time())}.json"
    payload = {"GeneratedAt": now_iso(), "Items": agg_list}

    try:
        s3.put_object(
            Bucket=s3_bucket,
            Key=key,
            Body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            ContentType="application/json"
        )
        s3_url = f"s3://{s3_bucket}/{key}"
        logger.info("Relatório salvo em %s", s3_url)
        return True, s3_url
    except ClientError as e:
        logger.exception("Erro ao salvar relatório: %s", e)
        return False, None

# -----------------------
# PUBLICAÇÃO NO CLOUDWATCH
# -----------------------

def publish_metrics_to_cloudwatch(metrics: List[Dict[str, Any]], namespace: str = CLOUDWATCH_NAMESPACE):
    """Publica métricas de acurácia e contagem de feedbacks no CloudWatch."""
    if not metrics:
        return
    try:
        cw_metrics = []
        for m in metrics:
            entry = {
                "MetricName": m["MetricName"],
                "Value": float(m["Value"]),
                "Unit": m.get("Unit", "None"),
                "Dimensions": m.get("Dimensions", [])
            }
            cw_metrics.append(entry)

        for i in range(0, len(cw_metrics), 20):
            cloudwatch.put_metric_data(Namespace=namespace, MetricData=cw_metrics[i:i + 20])

        logger.debug("Métricas enviadas ao CloudWatch")
    except ClientError:
        logger.exception("Falha ao enviar métricas CloudWatch")

# -----------------------
# REGISTRO DE AUDITORIA
# -----------------------

def write_audit(entry: Dict[str, Any]):
    """Grava entrada de auditoria de execução."""
    table = _table(ANALYTICS_AUDIT_TABLE)
    if not table:
        return False
    try:
        entry["PK"] = f"AUDIT#{entry.get('TenantID','UNKNOWN')}#{int(time.time())}"
        table.put_item(Item=entry)
        logger.debug("Auditoria gravada PK=%s", entry["PK"])
        return True
    except ClientError:
        logger.exception("Falha ao gravar auditoria")
        return False

# -----------------------
# PROCESSAMENTO PRINCIPAL
# -----------------------

def process_feedback_messages(messages: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Processa mensagens recebidas e gera ações de retraining."""
    processed = []

    # Grava todos os feedbacks recebidos
    for msg in messages:
        ok = persist_raw_feedback(msg)
        processed.append({"TenantID": msg.get("TenantID"), "CaseID": msg.get("CaseID"), "Persisted": ok})

    # Agrupa por modelo/tenant/tipo
    keys = set((m.get("ModelVersion", "default"), m.get("TenantID", "UNKNOWN"), m.get("ProcessType", "Judicial")) for m in messages)
    agg_results = []
    retrain_actions = []

    for model_version, tenant, ptype in keys:
        # Agrega métricas
        agg = aggregate_metrics(model_version, tenant, ptype, WINDOW_HOURS)
        agg_results.append(agg)

        count = agg.get("Count", 0)
        avg = agg.get("AvgScore") or 1.0
        historical_avg = get_historical_baseline(model_version, tenant, ptype)

        # Detecta drift
        drift = detect_performance_drift(avg, historical_avg)

        # Se média < limiar ou drift detectado, dispara retraining
        if (count >= RETRAIN_MIN_COUNT and avg < RETRAIN_THRESHOLD) or drift:
            payload = {
                "ModelVersion": model_version,
                "TenantID": tenant,
                "ProcessType": ptype,
                "AvgScore": avg,
                "Count": count,
                "Reason": "avg_below_threshold" if avg < RETRAIN_THRESHOLD else "drift_detected",
                "TriggerTimestamp": now_iso()
            }
            ok, ref = trigger_retrain(payload)
            retrain_actions.append({"TenantID": tenant, "ModelVersion": model_version, "RetrainTriggered": ok, "Ref": ref})

            # Registra auditoria
            write_audit({"TenantID": tenant, "Action": "Retrain", "Details": payload, "Timestamp": now_iso()})

        # Publica métricas no CloudWatch
        publish_metrics_to_cloudwatch([
            {"MetricName": "AvgAccuracy", "Value": avg, "Dimensions": [{"Name": "Tenant", "Value": tenant}]},
            {"MetricName": "FeedbackCount", "Value": count, "Unit": "Count", "Dimensions": [{"Name": "Tenant", "Value": tenant}]}
        ])

    # Gera relatório final
    ok, s3_url = generate_report(agg_results)

    return {"Processed": len(processed), "Aggregates": agg_results, "RetrainActions": retrain_actions, "ReportS3": s3_url}

# -----------------------
# BASELINE HISTÓRICO
# -----------------------

def get_historical_baseline(model_version: str, tenant: str, ptype: str, lookback_days: int = 30) -> Optional[float]:
    """Calcula média histórica de acurácia (últimos 30 dias)."""
    table = _table(ANALYTICS_FEEDBACK_TABLE)
    if not table:
        return None

    cutoff_start = datetime.utcnow() - timedelta(days=lookback_days)
    cutoff_iso = cutoff_start.strftime("%Y-%m-%dT%H:%M:%SZ")

    try:
        response = table.scan(
            FilterExpression="#mv = :mv and TenantID = :tid and ProcessType = :pt and Timestamp >= :ws",
            ExpressionAttributeNames={"#mv": "ModelVersion"},
            ExpressionAttributeValues={":mv": model_version, ":tid": tenant, ":pt": ptype, ":ws": cutoff_iso},
            ProjectionExpression="SimilarityScore"
        )
        items = response.get("Items", [])
        scores = [float(x.get("SimilarityScore", 0)) for x in items]
        if not scores:
            return None
        return sum(scores) / len(scores)
    except ClientError:
        logger.exception("Erro ao obter baseline histórico")
        return None

# -----------------------
# HANDLER PRINCIPAL
# -----------------------

def lambda_handler(event: Dict[str, Any], context=None) -> Dict[str, Any]:
    """Ponto de entrada principal do Lambda."""
    logger.info("TOOL_Judicial_Analytics_v2 iniciado")

    # Determina origem (SNS ou invocação direta)
    if "Records" in event and event["Records"][0].get("Sns"):
        messages = parse_sns_event(event)
    elif "messages" in event:
        messages = event["messages"]
    else:
        logger.warning("Nenhuma mensagem válida encontrada.")
        return {"status": "no_messages"}

    # Normaliza campos
    for m in messages:
        if "SimilarityScore" not in m and "AccuracyScore" in m:
            m["SimilarityScore"] = m["AccuracyScore"]
        m.setdefault("Timestamp", now_iso())
        m.setdefault("ModelVersion", "default")

    # Executa processamento
    result = process_feedback_messages(messages)
    logger.info("Execução concluída: %s", result)
    return {"status": "ok", "result": result}

# -----------------------
# TESTE LOCAL
# -----------------------

if __name__ == "__main__":
    """Permite rodar localmente para testes."""
    sample = {
        "messages": [
            {"TenantID": "TRF3", "CaseID": "JDC-001", "ProcessType": "Judicial", "SimilarityScore": 0.72, "ModelVersion": "bertimbau-iabs-v2.3"},
            {"TenantID": "TRF3", "CaseID": "JDC-002", "ProcessType": "Judicial", "SimilarityScore": 0.68, "ModelVersion": "bertimbau-iabs-v2.3"}
        ]
    }
    print(json.dumps(lambda_handler(sample), indent=2, ensure_ascii=False))
     