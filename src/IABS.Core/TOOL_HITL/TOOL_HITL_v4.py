#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_HITL_v4.py

Human-In-The-Loop (HITL) service for IABS Multitenant SaaS (Administrative flow).
- Endpoint REST (FastAPI) for reviewers to fetch tasks, submit decisions and comments.
- Validates JWT (Cognito JWKS) for authentication.
- Persists tasks and audit trail in DynamoDB.
- Stores snapshots (before/after) in S3.
- Publishes feedback messages to SNS for TOOL_Model_Feedback_Trainer.
- Emits CloudWatch custom metrics.
- Lambda handler compatible with API Gateway Proxy events.
- Supports local "SIMULATE" mode (no AWS calls) for dev/test.

Environment variables expected:
- HITL_TABLE                -> DynamoDB table for tasks (PK = "TASK#<Tenant>#<CaseID>#<audit_id>")
- AUDIT_TABLE               -> DynamoDB table for audit logs (optional)
- HITL_S3_BUCKET            -> S3 bucket to store snapshots (before/after)
- FEEDBACK_SNS_TOPIC_ARN    -> SNS topic ARN used by TOOL_Model_Feedback_Trainer_v2
- CLOUDWATCH_NAMESPACE      -> namespace for custom metrics (default: "IABS/HITL")
- COGNITO_JWKS_URL          -> JWKS URL for Cognito (or other OIDC provider)
- COGNITO_AUDIENCE          -> expected audience (client id) in JWT
- SIMULATE                  -> "true" to run in simulation mode without AWS calls
- LOG_LEVEL                 -> INFO/DEBUG

Author: Aurora StarChain / IABS
Version: v4
"""

import os
import json
import time
import uuid
import logging
import base64
import hashlib
from typing import Dict, Any, Optional, List
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

# Optional local server
from fastapi import FastAPI, HTTPException, Request, Depends
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
import jwt  # PyJWT

# ---------------
# Config / Env
# ---------------
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
HITL_TABLE = os.getenv("HITL_TABLE", "IABS_HITLTasks")
AUDIT_TABLE = os.getenv("AUDIT_TABLE", "IABS_AuditTrail")
HITL_S3_BUCKET = os.getenv("HITL_S3_BUCKET", "")
FEEDBACK_SNS_TOPIC_ARN = os.getenv("FEEDBACK_SNS_TOPIC_ARN", "")
CLOUDWATCH_NAMESPACE = os.getenv("CLOUDWATCH_NAMESPACE", "IABS/HITL")
COGNITO_JWKS_URL = os.getenv("COGNITO_JWKS_URL", "")  # ex: https://cognito-idp.{region}.amazonaws.com/{userpool}/.well-known/jwks.json
COGNITO_AUDIENCE = os.getenv("COGNITO_AUDIENCE", "")  # expected client id / audience
SIMULATE = os.getenv("SIMULATE", "false").lower() == "true"

# init logging
logger = logging.getLogger("TOOL_HITL_v4")
logger.setLevel(LOG_LEVEL)

# ---------------
# AWS clients (lazy init)
# ---------------
_session = None
_dynamodb = None
_s3 = None
_sns = None
_cw = None

def aws_session():
    global _session
    if _session is None:
        _session = boto3.session.Session()
    return _session

def dynamodb():
    global _dynamodb
    if SIMULATE:
        return None
    if _dynamodb is None:
        _dynamodb = aws_session().resource("dynamodb")
    return _dynamodb

def s3_client():
    global _s3
    if SIMULATE:
        return None
    if _s3 is None:
        _s3 = aws_session().client("s3")
    return _s3

def sns_client():
    global _sns
    if SIMULATE:
        return None
    if _sns is None:
        _sns = aws_session().client("sns")
    return _sns

def cloudwatch_client():
    global _cw
    if SIMULATE:
        return None
    if _cw is None:
        _cw = aws_session().client("cloudwatch")
    return _cw

# ---------------
# JWT / JWKS utilities (cache)
# ---------------
_jwks_cache = {"keys": [], "fetched_at": 0}
JWKS_TTL = 60 * 60  # 1 hour

def get_jwks() -> Dict[str, Any]:
    """Fetch JWKS from COGNITO_JWKS_URL with simple caching."""
    import requests
    now = time.time()
    if not COGNITO_JWKS_URL:
        raise RuntimeError("COGNITO_JWKS_URL not configured")
    if _jwks_cache["keys"] and (now - _jwks_cache["fetched_at"] < JWKS_TTL):
        return _jwks_cache
    resp = requests.get(COGNITO_JWKS_URL, timeout=5)
    resp.raise_for_status()
    jwks = resp.json()
    _jwks_cache["keys"] = jwks.get("keys", [])
    _jwks_cache["fetched_at"] = now
    return _jwks_cache

def validate_jwt(token: str) -> Dict[str, Any]:
    """Validate JWT using JWKS. Returns payload if valid, else raises."""
    if not token:
        raise HTTPException(status_code=401, detail="Missing token")
    jwks_entry = get_jwks()
    keys = jwks_entry.get("keys", [])
    unverified_header = jwt.get_unverified_header(token)
    kid = unverified_header.get("kid")
    key = next((k for k in keys if k.get("kid") == kid), None)
    if not key:
        raise HTTPException(status_code=401, detail="Invalid token (kid)")
    from jwt.algorithms import RSAAlgorithm
    public_key = RSAAlgorithm.from_jwk(json.dumps(key))
    try:
        payload = jwt.decode(token, public_key, algorithms=[unverified_header.get("alg")], audience=COGNITO_AUDIENCE)
        return payload
    except Exception as e:
        logger.exception("JWT validation failed: %s", e)
        raise HTTPException(status_code=401, detail="Token validation failed")

# FastAPI security dependency
bearer_scheme = HTTPBearer(auto_error=False)

def jwt_auth_dependency(credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer_scheme)):
    """FastAPI dependency to validate Authorization header."""
    if SIMULATE:
        # in simulate mode, accept any request with header X-SIMULATE-USER for identification
        return {"sub": "simulate-user", "email": "simulate@example.com"}
    if not credentials:
        raise HTTPException(status_code=401, detail="Missing auth credentials")
    token = credentials.credentials
    return validate_jwt(token)

# ---------------
# Helpers: IDs, timestamps, keys
# ---------------
def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()

def gen_audit_id() -> str:
    return uuid.uuid4().hex

def task_pk(tenant: str, case_id: str, audit_id: str) -> str:
    return f"TASK#{tenant}#{case_id}#{audit_id}"

def snapshot_s3_key(tenant: str, case_id: str, audit_id: str, which: str) -> str:
    ts = int(time.time())
    return f"hitl_snapshots/{tenant}/{case_id}/{audit_id}/{which}_{ts}.json"

# ---------------
# Core functions
# ---------------
def create_review_task(payload: Dict[str, Any]) -> Dict[str, Any]:
    """
    Cria uma tarefa HITL.
    Espera payload com: TenantID, CaseID, CaseType, DecisionAI, DecisionReal (opcional), Reason, ModelKey, Score
    Retorna task metadata.
    """
    tenant = payload.get("TenantID")
    case_id = payload.get("CaseID")
    if not tenant or not case_id:
        raise ValueError("TenantID and CaseID required")

    audit_id = gen_audit_id()
    pk = task_pk(tenant, case_id, audit_id)
    created_at = now_iso()

    task_item = {
        "PK": pk,
        "TenantID": tenant,
        "CaseID": case_id,
        "AuditID": audit_id,
        "CaseType": payload.get("ProcessType", "Administrative"),
        "DecisionAI": payload.get("DecisionAI"),
        "DecisionReal": payload.get("DecisionReal"),
        "ModelKey": payload.get("ModelKey", "default"),
        "Score": float(payload.get("Score", 0.0)),
        "Reason": payload.get("Reason"),
        "Status": "OPEN",
        "AssignedTo": None,
        "CreatedAt": created_at,
        "UpdatedAt": created_at,
        "Metadata": payload.get("Metadata", {})
    }

    # persist in DynamoDB
    if SIMULATE:
        logger.info("SIMULATE create_review_task -> %s", task_item)
    else:
        try:
            _table = dynamodb().Table(HITL_TABLE)
            _table.put_item(Item=task_item)
            logger.info("HITL task created PK=%s", pk)
        except Exception as e:
            logger.exception("Failed to persist HITL task: %s", e)
            raise

    # store pre-snapshot to S3 (if provided DecisionAI/DecisionReal)
    snapshot_urls = {}
    if HITL_S3_BUCKET and (task_item.get("DecisionAI") or task_item.get("DecisionReal")):
        try:
            s3 = s3_client()
            if s3:
                if task_item.get("DecisionAI"):
                    key_ai = snapshot_s3_key(tenant, case_id, audit_id, "before_ai")
                    s3.put_object(Bucket=HITL_S3_BUCKET, Key=key_ai, Body=json.dumps({"DecisionAI": task_item["DecisionAI"]}, ensure_ascii=False).encode("utf-8"), ContentType="application/json")
                    snapshot_urls["before_ai"] = f"s3://{HITL_S3_BUCKET}/{key_ai}"
                if task_item.get("DecisionReal"):
                    key_real = snapshot_s3_key(tenant, case_id, audit_id, "before_real")
                    s3.put_object(Bucket=HITL_S3_BUCKET, Key=key_real, Body=json.dumps({"DecisionReal": task_item["DecisionReal"]}, ensure_ascii=False).encode("utf-8"), ContentType="application/json")
                    snapshot_urls["before_real"] = f"s3://{HITL_S3_BUCKET}/{key_real}"
        except Exception:
            logger.exception("Failed to write pre-snapshot to S3")

    # emit metric
    emit_metric("HITLTaskCreated", 1, {"Tenant": tenant, "CaseType": task_item["CaseType"]})

    result = {"TaskPK": pk, "AuditID": audit_id, "CreatedAt": created_at, "SnapshotURLs": snapshot_urls}
    return result

def assign_to_reviewer(task_pk: str, reviewer_id: str) -> Dict[str, Any]:
    """Atribui tarefa a um revisor (simple update)."""
    if SIMULATE:
        logger.info("SIMULATE assign_to_reviewer %s -> %s", task_pk, reviewer_id)
        return {"TaskPK": task_pk, "AssignedTo": reviewer_id, "Status": "ASSIGNED", "UpdatedAt": now_iso()}

    table = dynamodb().Table(HITL_TABLE)
    try:
        resp = table.update_item(
            Key={"PK": task_pk},
            UpdateExpression="SET AssignedTo = :a, #st = :s, UpdatedAt = :u",
            ExpressionAttributeNames={"#st": "Status"},
            ExpressionAttributeValues={":a": reviewer_id, ":s": "ASSIGNED", ":u": now_iso()},
            ReturnValues="ALL_NEW"
        )
        logger.info("Assigned task %s to %s", task_pk, reviewer_id)
        return resp.get("Attributes", {})
    except Exception:
        logger.exception("Failed to assign reviewer")
        raise

def collect_human_feedback(task_pk: str, reviewer_payload: Dict[str, Any], reviewer_identity: Dict[str, Any]) -> Dict[str, Any]:
    """
    Recebe decisão humana do revisor e realiza:
    - armazena snapshot 'after' em S3,
    - atualiza tarefa (Status=COMPLETED),
    - gera audit entry,
    - publica feedback para SNS (se Score/ForcePublish policy),
    - retorna resumo.
    reviewer_payload: {DecisionFinal, Comments, ForcePublish (bool)}
    reviewer_identity: decoded JWT payload with sub/email etc.
    """
    # fetch existing task
    if SIMULATE:
        # In simulate mode, task is passed in payload or we use dummy
        existing = {
            "PK": task_pk, "TenantID": "SIM", "CaseID": "SIM-1", "AuditID": "sim", "DecisionAI": "simAI",
            "DecisionReal": "simReal", "ModelKey": "default", "Score": 0.5
        }
    else:
        try:
            table = dynamodb().Table(HITL_TABLE)
            res = table.get_item(Key={"PK": task_pk})
            existing = res.get("Item")
            if not existing:
                raise KeyError("Task not found")
        except Exception as e:
            logger.exception("Failed to fetch task %s: %s", task_pk, e)
            raise HTTPException(status_code=404, detail="Task not found")

    # create after snapshot
    audit_id = existing.get("AuditID", gen_audit_id())
    tenant = existing.get("TenantID")
    case_id = existing.get("CaseID")

    snapshot_urls = {}
    if HITL_S3_BUCKET and reviewer_payload.get("DecisionFinal"):
        try:
            s3 = s3_client()
            if s3:
                key_final = snapshot_s3_key(tenant, case_id, audit_id, "after_final")
                s3.put_object(Bucket=HITL_S3_BUCKET, Key=key_final, Body=json.dumps({"DecisionFinal": reviewer_payload.get("DecisionFinal")}, ensure_ascii=False).encode("utf-8"), ContentType="application/json")
                snapshot_urls["after_final"] = f"s3://{HITL_S3_BUCKET}/{key_final}"
        except Exception:
            logger.exception("Failed to write after-snapshot to S3")

    # update task status and store reviewer info
    updated = {}
    if SIMULATE:
        updated = {"PK": task_pk, "Status": "COMPLETED", "AssignedTo": reviewer_identity.get("sub", "simulate"), "UpdatedAt": now_iso()}
    else:
        try:
            table = dynamodb().Table(HITL_TABLE)
            resp = table.update_item(
                Key={"PK": task_pk},
                UpdateExpression="SET #st = :s, UpdatedAt = :u, Reviewer = :r, DecisionFinal = :d, Comments = :c",
                ExpressionAttributeNames={"#st": "Status"},
                ExpressionAttributeValues={
                    ":s": "COMPLETED",
                    ":u": now_iso(),
                    ":r": reviewer_identity.get("sub"),
                    ":d": reviewer_payload.get("DecisionFinal"),
                    ":c": reviewer_payload.get("Comments", "")
                },
                ReturnValues="ALL_NEW"
            )
            updated = resp.get("Attributes", {})
        except Exception:
            logger.exception("Failed to update task status")
            raise

    # audit log creation
    audit_entry = {
        "PK": f"AUDIT#{tenant}#{case_id}#{audit_id}",
        "TenantID": tenant,
        "CaseID": case_id,
        "AuditID": audit_id,
        "Action": "HITL_REVIEW_COMPLETED",
        "Reviewer": reviewer_identity.get("sub"),
        "ReviewerEmail": reviewer_identity.get("email"),
        "DecisionFinal": reviewer_payload.get("DecisionFinal"),
        "Comments": reviewer_payload.get("Comments"),
        "Snapshots": snapshot_urls,
        "Timestamp": now_iso()
    }
    if not SIMULATE:
        try:
            _table = dynamodb().Table(AUDIT_TABLE)
            _table.put_item(Item=audit_entry)
        except Exception:
            logger.exception("Failed to write audit entry")

    # publish feedback to SNS if necessary
    publish_payload = {
        "TenantID": tenant,
        "CaseID": case_id,
        "ProcessType": existing.get("CaseType", "Administrative"),
        "ModelKey": existing.get("ModelKey", "default"),
        "SimilarityScore": float(existing.get("Score", 0.0)),   # original score; reviewer could update
        "DecisionIA": existing.get("DecisionAI"),
        "DecisionReal": existing.get("DecisionReal"),
        "DecisionFinal": reviewer_payload.get("DecisionFinal"),
        "Reviewer": reviewer_identity.get("sub"),
        "ReviewerEmail": reviewer_identity.get("email"),
        "AuditID": audit_id,
        "Timestamp": now_iso(),
        "ForcePublish": bool(reviewer_payload.get("ForcePublish", False))
    }

    # Decide publish policy: publish if ForcePublish or original score below threshold OR reviewer forced
    # We'll publish always when ForcePublish true; otherwise when score < 0.75 (configurable) 
    publish = publish_payload["ForcePublish"] or (publish_payload["SimilarityScore"] < float(os.getenv("HITL_PUBLISH_THRESHOLD", "0.75")))
    publish_ok = False
    if publish:
        try:
            publish_ok = publish_feedback_sns(publish_payload)
        except Exception:
            logger.exception("Failed to publish feedback to SNS")

    # emit metric HITLReviewed
    emit_metric("HITLReviewed", 1, {"Tenant": tenant, "CaseType": existing.get("CaseType", "Administrative")})

    return {"updated": updated, "audit": audit_entry, "snapshot_urls": snapshot_urls, "published": publish_ok}

def publish_feedback_sns(payload: Dict[str, Any]) -> bool:
    """Publica o payload em SNS (FEEDBACK_SNS_TOPIC_ARN) para TOOL_Model_Feedback_Trainer."""
    if SIMULATE:
        logger.info("SIMULATE publish_feedback_sns -> %s", payload)
        return True
    if not FEEDBACK_SNS_TOPIC_ARN:
        logger.warning("FEEDBACK_SNS_TOPIC_ARN not configured; skipping publish")
        return False
    try:
        sns = sns_client()
        resp = sns.publish(TopicArn=FEEDBACK_SNS_TOPIC_ARN, Message=json.dumps(payload, ensure_ascii=False), Subject=f"IABS HITL Feedback {payload.get('TenantID')} {payload.get('CaseID')}")
        logger.info("Published feedback to SNS MessageId=%s", resp.get("MessageId"))
        return True
    except Exception:
        logger.exception("SNS publish failed")
        return False

def emit_metric(name: str, value: float, dimensions: Dict[str, str] = None):
    """Emite métrica custom no CloudWatch."""
    if SIMULATE:
        logger.debug("SIMULATE emit_metric %s=%s dims=%s", name, value, dimensions)
        return
    try:
        dims = [{"Name": k, "Value": v} for k, v in (dimensions or {}).items()]
        cw = cloudwatch_client()
        cw.put_metric_data(Namespace=CLOUDWATCH_NAMESPACE, MetricData=[{"MetricName": name, "Value": float(value), "Dimensions": dims, "Unit": "Count"}])
    except Exception:
        logger.exception("Failed to put metric data")

# ---------------
# FastAPI app (local / dev)
# ---------------
app = FastAPI(title="TOOL_HITL_v4 - IABS Human-In-The-Loop")

@app.post("/hitl/create", summary="Criar tarefa HITL")
async def http_create_task(request: Request, payload: Dict[str, Any], user=Depends(jwt_auth_dependency)):
    try:
        res = create_review_task(payload)
        return {"status": "ok", "task": res}
    except Exception as e:
        logger.exception("create task failed")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/hitl/assign", summary="Atribuir tarefa a revisor")
async def http_assign_task(body: Dict[str, Any], user=Depends(jwt_auth_dependency)):
    task_pk = body.get("TaskPK")
    reviewer = body.get("Reviewer")
    if not task_pk or not reviewer:
        raise HTTPException(status_code=400, detail="TaskPK and Reviewer required")
    res = assign_to_reviewer(task_pk, reviewer)
    return {"status": "ok", "updated": res}

@app.post("/hitl/submit/{task_pk}", summary="Submeter revisão humana")
async def http_submit_review(task_pk: str, body: Dict[str, Any], user=Depends(jwt_auth_dependency)):
    # user is JWT payload
    try:
        result = collect_human_feedback(task_pk, body, user)
        return {"status": "ok", "result": result}
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("submit review failed")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/hitl/task/{task_pk}", summary="Detahes da tarefa")
async def http_get_task(task_pk: str, user=Depends(jwt_auth_dependency)):
    if SIMULATE:
        return {"PK": task_pk, "Status": "SIMULATE"}
    try:
        table = dynamodb().Table(HITL_TABLE)
        res = table.get_item(Key={"PK": task_pk})
        item = res.get("Item")
        if not item:
            raise HTTPException(status_code=404, detail="Task not found")
        return {"status": "ok", "task": item}
    except Exception:
        logger.exception("get task failed")
        raise HTTPException(status_code=500, detail="internal_error")

# ---------------
# Lambda handler (API Gateway Proxy compatible)
# ---------------
def lambda_handler(event: Dict[str, Any], context=None):
    """
    Lambda entrypoint for API Gateway proxy (simple router).
    Próposito: compatibilidade se não desejar usar FastAPI/Lambda integration.
    Suporta:
      - POST /hitl/create
      - POST /hitl/assign
      - POST /hitl/submit/{task_pk}
      - GET  /hitl/task/{task_pk}
    Requer Authorization header with Bearer JWT (unless SIMULATE).
    """
    logger.info("Lambda invoked, path=%s method=%s", event.get("path"), event.get("httpMethod"))
    path = event.get("path", "")
    method = event.get("httpMethod", "GET")
    headers = event.get("headers") or {}
    auth = headers.get("Authorization") or headers.get("authorization")
    try:
        user = jwt_auth_dependency(HTTPAuthorizationCredentials(scheme="Bearer", credentials=(auth.split(" ")[1] if auth else ""))) if not SIMULATE else {"sub": "simulate", "email": "simulate@example.com"}
    except HTTPException as e:
        return {"statusCode": 401, "body": json.dumps({"error": e.detail})}

    body = {}
    if event.get("body"):
        try:
            body = json.loads(event["body"])
        except Exception:
            body = {}

    try:
        if path.endswith("/hitl/create") and method == "POST":
            res = create_review_task(body)
            return {"statusCode": 200, "body": json.dumps({"status": "ok", "task": res}, ensure_ascii=False)}
        if path.endswith("/hitl/assign") and method == "POST":
            task_pk = body.get("TaskPK"); reviewer = body.get("Reviewer")
            if not task_pk or not reviewer:
                return {"statusCode":400, "body": json.dumps({"error":"TaskPK and Reviewer required"})}
            updated = assign_to_reviewer(task_pk, reviewer)
            return {"statusCode":200, "body": json.dumps({"status":"ok","updated":updated}, ensure_ascii=False)}
        if path.startswith("/hitl/submit") and method == "POST":
            # path: /hitl/submit/{task_pk}
            parts = path.strip("/").split("/")
            if len(parts) >= 3:
                task_pk = parts[2]
                result = collect_human_feedback(task_pk, body, user)
                return {"statusCode":200, "body": json.dumps({"status":"ok", "result": result}, ensure_ascii=False)}
            else:
                return {"statusCode":400, "body": json.dumps({"error":"invalid path"})}
        if path.startswith("/hitl/task") and method == "GET":
            parts = path.strip("/").split("/")
            if len(parts) >= 3:
                task_pk = parts[2]
                if SIMULATE:
                    return {"statusCode":200, "body": json.dumps({"PK":task_pk, "Status":"SIMULATE"})}
                table = dynamodb().Table(HITL_TABLE)
                res = table.get_item(Key={"PK": task_pk})
                item = res.get("Item")
                if not item:
                    return {"statusCode":404, "body": json.dumps({"error":"not found"})}
                return {"statusCode":200, "body": json.dumps({"status":"ok","task":item}, ensure_ascii=False)}
        return {"statusCode":404, "body": json.dumps({"error":"not found"})}
    except HTTPException as e:
        return {"statusCode": e.status_code, "body": json.dumps({"error": str(e.detail)})}
    except Exception as e:
        logger.exception("Uncaught error in lambda handler: %s", e)
        return {"statusCode":500, "body": json.dumps({"error":"internal_error","detail":str(e)})}

# ---------------
# If run as script, start uvicorn for local dev
# ---------------
if __name__ == "__main__":
    import uvicorn
    port = int(os.getenv("PORT", "8000"))
    logger.info("Starting FastAPI (SIMULATE=%s) on port %d", SIMULATE, port)
    uvicorn.run("TOOL_HITL_v4:app", host="0.0.0.0", port=port, reload=True)
