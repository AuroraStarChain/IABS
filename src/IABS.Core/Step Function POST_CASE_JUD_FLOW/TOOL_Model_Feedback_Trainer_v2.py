#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_Model_Feedback_Trainer_v2.py

Lambda: TOOL responsável por consumir feedbacks de acurácia (SNS -> Lambda),
agregar métricas, decidir re-treinar modelos e orquestrar re-training via
Step Functions (recomendado) ou SageMaker Training Job (fallback).

Funcionalidades principais:
- Persiste feedbacks em DynamoDB (FEEDBACK_TABLE)
- Calcula média de acurácia por (ModelKey, TenantID, Context)
- Dispara re-training quando média < RETRAIN_THRESHOLD
- Atualiza Model Registry (opcional)
- Gera relatório em S3 e notifica via SNS/SES

Variáveis de ambiente esperadas:
- FEEDBACK_TABLE                 (DynamoDB) - tabela para feedbacks
- ACCUM_TABLE                    (DynamoDB) - tabela para agregações/estatísticas (opcional)
- AUDIT_TABLE                    (DynamoDB) - tabela para logs de auditoria (opcional)
- FEEDBACK_S3_BUCKET             (S3) - bucket para relatórios
- RETRAIN_THRESHOLD              (float) default 0.75
- WINDOW_HOURS                   (int)  janela para agregação (ex: 168)
- STATE_MACHINE_ARN              (ARN Step Functions) - preferido para orquestração de retrain
- SAGEMAKER_TRAINING_ROLE        (IAM Role) usado para SageMaker training job
- SAGEMAKER_TRAINING_IMAGE       (container image URI) - para job SageMaker (fallback)
- SAGEMAKER_INSTANCE_TYPE        (e.g., ml.m5.xlarge)
- SAGEMAKER_INSTANCE_COUNT       (int)
- MODEL_PACKAGE_GROUP_NAME       (opcional) - para Model Registry updates
- NOTIFICATION_SNS_ARN           (opcional) - para alertas operacionais
- NOTIFICATION_EMAIL             (opcional) - endereço (SES) para reports
- LOG_LEVEL                      INFO/DEBUG

Autor: Aurora StarChain / IABS
Versão: 2.0
"""

import os
import json
import time
import logging
import uuid
from decimal import Decimal
from typing import Dict, Any, List, Optional, Tuple
from datetime import datetime, timedelta

import boto3
from botocore.exceptions import ClientError

# -----------------------------
# Config / env
# -----------------------------
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
FEEDBACK_TABLE = os.getenv("FEEDBACK_TABLE", "IABS_Feedbacks")
ACCUM_TABLE = os.getenv("ACCUM_TABLE", "IABS_FeedbackAggregates")
AUDIT_TABLE = os.getenv("AUDIT_TABLE", "IABS_AuditTrail")
FEEDBACK_S3_BUCKET = os.getenv("FEEDBACK_S3_BUCKET", "")
RETRAIN_THRESHOLD = float(os.getenv("RETRAIN_THRESHOLD", "0.75"))
WINDOW_HOURS = int(os.getenv("WINDOW_HOURS", "168"))  # default: 7 dias
STATE_MACHINE_ARN = os.getenv("STATE_MACHINE_ARN", "")  # preferido para orquestração
SAGEMAKER_TRAINING_ROLE = os.getenv("SAGEMAKER_TRAINING_ROLE", "")
SAGEMAKER_TRAINING_IMAGE = os.getenv("SAGEMAKER_TRAINING_IMAGE", "")
SAGEMAKER_INSTANCE_TYPE = os.getenv("SAGEMAKER_INSTANCE_TYPE", "ml.m5.xlarge")
SAGEMAKER_INSTANCE_COUNT = int(os.getenv("SAGEMAKER_INSTANCE_COUNT", "1"))
MODEL_PACKAGE_GROUP_NAME = os.getenv("MODEL_PACKAGE_GROUP_NAME", "")
NOTIFICATION_SNS_ARN = os.getenv("NOTIFICATION_SNS_ARN", "")
NOTIFICATION_EMAIL = os.getenv("NOTIFICATION_EMAIL", "")
AWS_REGION = os.getenv("AWS_REGION", boto3.session.Session().region_name or "us-east-1")

# -----------------------------
# Logging & AWS clients
# -----------------------------
logger = logging.getLogger("TOOL_Model_Feedback_Trainer_v2")
logger.setLevel(LOG_LEVEL)

session = boto3.session.Session(region_name=AWS_REGION)
dynamodb = session.resource("dynamodb")
ddb_client = session.client("dynamodb")
s3 = session.client("s3")
sns = session.client("sns")
sts = session.client("sts")
stepfunctions = session.client("stepfunctions")
sagemaker = session.client("sagemaker")
ses = session.client("ses")

# DynamoDB Tables (lazy)
def _table(name: str):
    return dynamodb.Table(name) if name else None

# -----------------------------
# Helpers utilitários
# -----------------------------
def now_iso() -> str:
    return datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")

def to_decimal(f: float) -> Decimal:
    """Converte float para Decimal para DynamoDB (exactness)."""
    return Decimal(str(round(float(f), 6)))

def parse_sns_event(event: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    Extrai mensagens do envelope SNS -> Lambda.
    Aceita: evento SNS padrão com Records[*].Sns.Message (JSON).
    Retorna lista de mensagens decodificadas (dict).
    """
    msgs = []
    for rec in event.get("Records", []):
        sns_rec = rec.get("Sns")
        if not sns_rec:
            continue
        body = sns_rec.get("Message")
        try:
            payload = json.loads(body)
        except Exception:
            payload = {"raw_message": body}
        msgs.append(payload)
    return msgs

# -----------------------------
# Persist Feedback individual
# -----------------------------
def persist_feedback(feedback: Dict[str, Any]) -> bool:
    """
    Persiste um registro de feedback em FEEDBACK_TABLE.
    Espera feedback com campos como:
      TenantID, CaseID, ProcessType, SimilarityScore, AccuracyLevel, Divergence, Timestamp, ModelKey (opcional)
    """
    if not FEEDBACK_TABLE:
        logger.warning("FEEDBACK_TABLE não configurado; pulando persistência.")
        return False
    item = {
        "PK": f"FEEDBACK#{feedback.get('TenantID') or 'UNKNOWN'}#{feedback.get('CaseID') or str(uuid.uuid4())}",
        "TenantID": feedback.get("TenantID"),
        "CaseID": feedback.get("CaseID"),
        "ProcessType": feedback.get("ProcessType"),
        "SimilarityScore": to_decimal(feedback.get("SimilarityScore", 0.0)),
        "AccuracyLevel": feedback.get("AccuracyLevel"),
        "Divergence": feedback.get("Divergence"),
        "ModelKey": feedback.get("ModelKey", "default"),
        "Timestamp": feedback.get("Timestamp", now_iso()),
        "Raw": json.dumps(feedback, ensure_ascii=False)
    }
    try:
        _table(FEEDBACK_TABLE).put_item(Item=item)
        logger.debug("Feedback persisted: %s", item["PK"])
        return True
    except ClientError as e:
        logger.exception("Erro ao persistir feedback no DynamoDB: %s", e)
        return False

# -----------------------------
# Agregação: calcular média por janela
# -----------------------------
def aggregate_metrics(model_key: str, tenant_id: str, process_type: str, window_hours: int = WINDOW_HOURS) -> Dict[str, Any]:
    """
    Agrega métricas recentes do FEEDBACK_TABLE para (model_key, tenant_id, process_type).
    Retorna dict com: count, avg_score, min, max, window_start, window_end.
    Observação: DynamoDB pode não ser ideal para consultas complexas; esse método usa scan com filtro de tempo.
    Em produção, prefira manter agregações incrementais em ACCUM_TABLE via stream/lambda.
    """
    table = _table(FEEDBACK_TABLE)
    window_start = datetime.utcnow() - timedelta(hours=window_hours)
    window_start_iso = window_start.strftime("%Y-%m-%dT%H:%M:%SZ")

    # NOTA: Para simplicidade usamos scan com FilterExpression - ok para volumes moderados.
    # Em produção, indexar por ModelKey + Timestamp (GSI) para query eficiente.
    try:
        fevals = []
        # Fazer scan paginado
        response = table.scan(
            FilterExpression="#mk = :mk and TenantID = :t and ProcessType = :p and Timestamp >= :ws",
            ExpressionAttributeNames={"#mk": "ModelKey"},
            ExpressionAttributeValues={":mk": model_key, ":t": tenant_id, ":p": process_type, ":ws": window_start_iso},
            ProjectionExpression="SimilarityScore, Timestamp"
        )
        items = response.get("Items", [])
        fevals.extend(items)
        # paginar
        while "LastEvaluatedKey" in response:
            response = table.scan(
                FilterExpression="#mk = :mk and TenantID = :t and ProcessType = :p and Timestamp >= :ws",
                ExpressionAttributeNames={"#mk": "ModelKey"},
                ExpressionAttributeValues={":mk": model_key, ":t": tenant_id, ":p": process_type, ":ws": window_start_iso},
                ProjectionExpression="SimilarityScore, Timestamp",
                ExclusiveStartKey=response["LastEvaluatedKey"]
            )
            items = response.get("Items", [])
            fevals.extend(items)
        # calcular estatísticas
        scores = []
        for it in fevals:
            score = float(it.get("SimilarityScore", 0))
            scores.append(score)
        count = len(scores)
        avg = sum(scores) / count if count else 1.0
        mn = min(scores) if count else 1.0
        mx = max(scores) if count else 1.0
        return {
            "ModelKey": model_key,
            "TenantID": tenant_id,
            "ProcessType": process_type,
            "WindowStart": window_start_iso,
            "WindowEnd": now_iso(),
            "Count": count,
            "AvgScore": round(avg, 4),
            "MinScore": round(mn, 4),
            "MaxScore": round(mx, 4)
        }
    except ClientError as e:
        logger.exception("Erro agregando metrics: %s", e)
        return {"error": str(e)}

# -----------------------------
# Trigger de re-training
# -----------------------------
def trigger_retraining_via_stepfunctions(payload: Dict[str, Any]) -> Tuple[bool, str]:
    """
    Inicia execução da Step Function (workflow de retraining).
    Retorna (ok, executionArn|error)
    """
    if not STATE_MACHINE_ARN:
        return False, "STATE_MACHINE_ARN not configured"
    try:
        name = f"retrain-{payload.get('ModelKey','model')}-{int(time.time())}"
        resp = stepfunctions.start_execution(
            stateMachineArn=STATE_MACHINE_ARN,
            name=name[:80],
            input=json.dumps(payload, default=str)
        )
        exec_arn = resp.get("executionArn")
        logger.info("StepFunctions started: %s", exec_arn)
        return True, exec_arn
    except ClientError as e:
        logger.exception("Erro ao iniciar StepFunctions: %s", e)
        return False, str(e)

def trigger_retraining_via_sagemaker(payload: Dict[str, Any]) -> Tuple[bool, str]:
    """
    Fallback: cria um SageMaker Training Job básico usando variáveis de ambiente.
    Em produção, prefira usar SageMaker Pipelines via StepFunctions.
    """
    if not SAGEMAKER_TRAINING_IMAGE or not SAGEMAKER_TRAINING_ROLE:
        return False, "SageMaker training config not provided"
    try:
        training_job_name = f"iabs-retrain-{payload.get('ModelKey','model')}-{int(time.time())}"
        sagemaker.create_training_job(
            TrainingJobName=training_job_name,
            AlgorithmSpecification={
                "TrainingImage": SAGEMAKER_TRAINING_IMAGE,
                "TrainingInputMode": "File"
            },
            RoleArn=SAGEMAKER_TRAINING_ROLE,
            InputDataConfig=payload.get("SageMakerInputDataConfig", []),
            OutputDataConfig={
                "S3OutputPath": payload.get("S3OutputPath") or f"s3://{FEEDBACK_S3_BUCKET}/retraining-output/"
            },
            ResourceConfig={
                "InstanceType": SAGEMAKER_INSTANCE_TYPE,
                "InstanceCount": SAGEMAKER_INSTANCE_COUNT,
                "VolumeSizeInGB": 30
            },
            StoppingCondition={"MaxRuntimeInSeconds": 3600 * 6},
            HyperParameters=payload.get("HyperParameters", {})
        )
        logger.info("SageMaker training job started: %s", training_job_name)
        return True, training_job_name
    except ClientError as e:
        logger.exception("Erro criando SageMaker training job: %s", e)
        return False, str(e)

# -----------------------------
# Atualiza Model Registry (opcional)
# -----------------------------
def update_model_registry(model_package_group: str, model_artifact_s3: str, metadata: Dict[str, Any]) -> Tuple[bool, str]:
    """
    Registra nova versão no Model Registry (ModelPackageGroup).
    Precisa de permissões sagemaker:CreateModelPackage, etc.
    """
    if not model_package_group:
        logger.info("Model package group not configured; skipping registry update.")
        return False, "no_model_package_group"
    try:
        response = sagemaker.create_model_package(
            ModelPackageName=f"{model_package_group}-{int(time.time())}",
            ModelPackageDescription="IABS retrained model package",
            InferenceSpecification={
                "Containers": [
                    {
                        "Image": SAGEMAKER_TRAINING_IMAGE,
                        "ModelDataUrl": model_artifact_s3
                    }
                ],
                "SupportedContentTypes": ["application/json"],
                "SupportedResponseMIMETypes": ["application/json"]
            },
            ModelApprovalStatus="PendingManualApproval",
            MetadataProperties={"CommitId": metadata.get("commit", "")}
        )
        pkg_arn = response.get("ModelPackageArn")
        logger.info("Model package created: %s", pkg_arn)
        return True, pkg_arn
    except ClientError as e:
        logger.exception("Erro ao criar model package: %s", e)
        return False, str(e)

# -----------------------------
# Gera relatório em S3 e notifica stakeholders
# -----------------------------
def generate_report_and_notify(summary: Dict[str, Any], s3_bucket: str = FEEDBACK_S3_BUCKET) -> Tuple[bool, str]:
    """
    Salva um relatório JSON em S3 e envia notificação via SNS/SES.
    """
    if not s3_bucket:
        logger.warning("FEEDBACK_S3_BUCKET não configurado; pulando geração de relatório.")
        return False, "no_bucket"

    key = f"reports/feedback_report_{int(time.time())}.json"
    try:
        body = json.dumps(summary, ensure_ascii=False).encode("utf-8")
        s3.put_object(Bucket=s3_bucket, Key=key, Body=body, ContentType="application/json")
        s3_url = f"s3://{s3_bucket}/{key}"
        logger.info("Relatório salvo em %s", s3_url)

        # notificações via SNS
        if NOTIFICATION_SNS_ARN:
            sns.publish(
                TopicArn=NOTIFICATION_SNS_ARN,
                Message=json.dumps({"reportS3": s3_url, "summary": summary}, ensure_ascii=False),
                Subject="IABS Feedback Trainer - Relatório gerado"
            )
        # notificações via SES (email) - opcional
        if NOTIFICATION_EMAIL:
            try:
                ses.send_email(
                    Source=NOTIFICATION_EMAIL,
                    Destination={"ToAddresses": [NOTIFICATION_EMAIL]},
                    Message={
                        "Subject": {"Data": "IABS Feedback Trainer - Relatório gerado"},
                        "Body": {"Text": {"Data": f"Relatório salvo: {s3_url}\nResumo:\n{json.dumps(summary, ensure_ascii=False, indent=2)}"}}
                    }
                )
            except ClientError:
                logger.exception("Falha ao enviar email via SES (opcional)")
        return True, s3_url
    except ClientError as e:
        logger.exception("Erro ao gravar relatório em S3: %s", e)
        return False, str(e)

# -----------------------------
# Handler principal (Lambda)
# -----------------------------
def lambda_handler(event: Dict[str, Any], context=None) -> Dict[str, Any]:
    """
    Entrada:
    - Evento SNS envelope com uma ou mais mensagens de feedback,
      ou evento invocado manualmente com 'messages': [ {...}, ... ]
    Cada feedback deve conter (pelo menos):
      TenantID, CaseID, ProcessType, SimilarityScore (0..1), ModelKey (opcional), Timestamp

    Fluxo:
    - extrai mensagens
    - persiste cada feedback
    - agrega por (ModelKey, TenantID, ProcessType)
    - se média < RETRAIN_THRESHOLD => dispara retrain
    - gera relatório resumido e notifica
    """
    logger.info("TOOL_Model_Feedback_Trainer_v2 invoked keys=%s", list(event.keys()))

    # 1) obter mensagens (suporta SNS envelope ou invocation direta)
    messages = []
    if "Records" in event and event["Records"] and event["Records"][0].get("Sns"):
        messages = parse_sns_event(event)
    else:
        # invocação direta: aceitar payload com 'messages' ou 'message'
        if "messages" in event:
            messages = event["messages"]
        elif "message" in event:
            messages = [event["message"]]
        else:
            logger.warning("Nenhuma mensagem detectada no evento.")
            return {"status": "no_messages"}

    # accum resumo
    processed = []
    retrain_candidates = {}  # chave: (ModelKey, TenantID, ProcessType) -> list of feedbacks

    for msg in messages:
        # normalizar campos mínimos
        tenant = msg.get("TenantID", "UNKNOWN")
        case_id = msg.get("CaseID", str(uuid.uuid4()))
        process_type = msg.get("ProcessType", "Judicial")
        score = float(msg.get("SimilarityScore", msg.get("AccuracyScore", 0.0)))
        model_key = msg.get("ModelKey", "default")
        ts = msg.get("Timestamp", now_iso())

        feedback = {
            "TenantID": tenant,
            "CaseID": case_id,
            "ProcessType": process_type,
            "SimilarityScore": score,
            "AccuracyLevel": msg.get("AccuracyLevel"),
            "Divergence": msg.get("Divergence"),
            "ModelKey": model_key,
            "Timestamp": ts,
            "Raw": msg
        }

        # persistir feedback
        ok = persist_feedback(feedback)
        processed.append({"TenantID": tenant, "CaseID": case_id, "Persisted": ok, "Score": score})

        # agrupar para avaliação
        key = (model_key, tenant, process_type)
        retrain_candidates.setdefault(key, []).append(feedback)

    # 2) Para cada candidato, calcular agregação real (usando janela global)
    summary_retrain_actions = []
    for (model_key, tenant, process_type), feeds in retrain_candidates.items():
        # Agregar consultando tabela (mais completa) para média real na janela
        agg = aggregate_metrics(model_key, tenant, process_type, window_hours=WINDOW_HOURS)
        if agg.get("error"):
            logger.warning("Aggregate error for %s: %s", (model_key, tenant, process_type), agg.get("error"))
            continue

        avg_score = float(agg.get("AvgScore", 1.0))
        count = agg.get("Count", 0)
        logger.info("Aggregate for model=%s tenant=%s type=%s -> avg=%s count=%s", model_key, tenant, process_type, avg_score, count)

        action = {"ModelKey": model_key, "TenantID": tenant, "ProcessType": process_type, "AvgScore": avg_score, "Count": count}

        # decidir retrain se média < threshold e count suficiente (ex: >=5)
        min_count = int(os.getenv("RETRAIN_MIN_COUNT", "5"))
        if count >= min_count and avg_score < RETRAIN_THRESHOLD:
            # montar payload para retrain
            payload = {
                "ModelKey": model_key,
                "TenantID": tenant,
                "ProcessType": process_type,
                "AvgScore": avg_score,
                "Count": count,
                "WindowStart": agg.get("WindowStart"),
                "WindowEnd": agg.get("WindowEnd"),
                "TriggerTimestamp": now_iso(),
                "Reason": f"avg_below_threshold_{RETRAIN_THRESHOLD}"
            }
            # prioritizar StepFunctions
            ok, ref = trigger_retraining_via_stepfunctions(payload)
            if not ok:
                ok, ref = trigger_retraining_via_sagemaker(payload)
            action.update({"RetrainTriggered": ok, "Reference": ref})
            # se retrain disparado, armazenar no resumo de ações e auditar
            summary_retrain_actions.append(action)
            publish_audit = {
                "PK": f"RETRAIN#{tenant}#{model_key}#{int(time.time())}",
                "ModelKey": model_key,
                "TenantID": tenant,
                "ProcessType": process_type,
                "AvgScore": to_decimal(avg_score),
                "Count": count,
                "Triggered": ok,
                "Reference": ref,
                "Timestamp": now_iso()
            }
            try:
                _table(AUDIT_TABLE).put_item(Item=publish_audit)
            except Exception:
                logger.exception("Falha ao gravar audit retrain")
        else:
            action.update({"RetrainTriggered": False, "Reason": "count_too_small_or_score_ok"})
        # sempre gerar resumo
        action["Aggregate"] = agg
    # 3) gerar relatório e notificar
    report = {
        "RunTimestamp": now_iso(),
        "ProcessedMessages": processed,
        "RetrainActions": summary_retrain_actions,
        "Threshold": RETRAIN_THRESHOLD
    }
    report_ok, report_ref = generate_report_and_notify(report)
    logger.info("Report generated ok=%s ref=%s", report_ok, report_ref)

    return {"status": "ok", "processed": len(processed), "retrain_actions": summary_retrain_actions, "report": report_ref}

# End of file
