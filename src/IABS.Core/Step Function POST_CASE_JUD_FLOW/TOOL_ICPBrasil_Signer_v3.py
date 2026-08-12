#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_ICPBrasil_Signer_v3.py

IABS Multitenant SaaS
Evolução do TOOL_ICPBrasil_Signer_v2.py.

NOVAS CAPACIDADES DA V3
-----------------------
1. Policy Resolver Multitenant em DynamoDB
   - TenantID + ProcessType + SignatureFormat + SubType
   - política ativa versionável
   - vigência temporal
   - política "AUTO" pode ser resolvida centralmente

2. Batch Signing
   - aceita Documents[] com múltiplos documentos
   - executa cada assinatura com isolamento de erro
   - retorno consolidado de sucesso/parcial/erro

3. Presigned S3 para documentos grandes
   - para documentos > INLINE_MAX_BYTES, não envia DocumentBase64
   - gera URL pré-assinada GET para o provider
   - provider pode devolver:
       a) SignedDocumentBase64
       b) SignedDocumentS3PresignedPutCompleted
       c) SignedDocumentURL / SignedDocumentS3URI

4. Controle de Alçada por ProcessType
   - regras em DynamoDB:
       TenantID + ProcessType + SubType
   - define:
       RequireHITL
       RequiredRoles
       MinApprovalCount
       SignatureFormat
       SignaturePolicy
       TimestampRequired
       AllowAutoSign
   - validações antes de assinatura

5. Integração direta com TOOL_HITL_v4
   - HTTP preferencial
   - cria tarefa HITL quando falta autorização/alçada
   - suporta retorno TaskPK/AuditID

6. Integração direta com TOOL_Judicial_Decision_Exporter_v4
   - notificação HTTP pós-assinatura
   - EventBridge continua sendo emitido
   - exporter recebe artefatos finais e evidências

7. Compatibilidade 2STE / Step Functions
8. Idempotência
9. S3 Object Lock opcional
10. Auditoria DynamoDB + EventBridge
11. Modo SIMULATE para POC

IMPORTANTE
----------
Este TOOL não armazena chave privada ICP-Brasil.
A assinatura real permanece delegada a Signing Provider/HSM/PSC compatível.
"""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import mimetypes
import os
import time
import uuid
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional, Tuple

import boto3
from botocore.exceptions import ClientError

try:
    import requests
except Exception:
    requests = None


# ===========================================================================
# CONFIGURAÇÃO
# ===========================================================================

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
AWS_REGION = os.getenv("AWS_REGION", boto3.session.Session().region_name or "sa-east-1")

SIGNED_DOCUMENT_BUCKET = os.getenv("SIGNED_DOCUMENT_BUCKET", "iabs-signed-documents")
SIGNING_TABLE = os.getenv("SIGNING_TABLE", "IABS_ICPBrasil_Signing")
AUDIT_TABLE = os.getenv("AUDIT_TABLE", "IABS_AuditTrail")

# Nova tabela de políticas multi-tenant.
SIGNING_POLICY_TABLE = os.getenv("SIGNING_POLICY_TABLE", "IABS_SigningPolicies")

# Nova tabela de alçadas.
SIGNING_AUTHORITY_TABLE = os.getenv("SIGNING_AUTHORITY_TABLE", "IABS_SigningAuthorityRules")

EVENT_BUS_NAME = os.getenv("EVENT_BUS_NAME", "default")

SIGNING_PROVIDER_URL = os.getenv("SIGNING_PROVIDER_URL", "").rstrip("/")
SIGNATURE_VERIFY_URL = os.getenv("SIGNATURE_VERIFY_URL", "").rstrip("/")
SIGNING_PROVIDER_SECRET_ID = os.getenv("SIGNING_PROVIDER_SECRET_ID", "")

# Integrações IABS.
HITL_API_URL = os.getenv("HITL_API_URL", "").rstrip("/")
JUDICIAL_EXPORTER_API_URL = os.getenv("JUDICIAL_EXPORTER_API_URL", "").rstrip("/")

# API key / bearer separados para chamadas internas IABS.
IABS_INTERNAL_API_KEY = os.getenv("IABS_INTERNAL_API_KEY", "")
IABS_INTERNAL_BEARER_TOKEN = os.getenv("IABS_INTERNAL_BEARER_TOKEN", "")

DEFAULT_SIGNATURE_FORMAT = os.getenv("DEFAULT_SIGNATURE_FORMAT", "PAdES")
DEFAULT_SIGNATURE_POLICY = os.getenv("DEFAULT_SIGNATURE_POLICY", "AUTO")

OBJECT_LOCK_MODE = os.getenv("OBJECT_LOCK_MODE", "").upper()
OBJECT_LOCK_RETAIN_DAYS = int(os.getenv("OBJECT_LOCK_RETAIN_DAYS", "0"))

REQUIRE_HITL_AUTHORIZATION = os.getenv("REQUIRE_HITL_AUTHORIZATION", "true").lower() == "true"

INLINE_MAX_BYTES = int(os.getenv("INLINE_MAX_BYTES", str(5 * 1024 * 1024)))
PRESIGNED_URL_EXPIRES = int(os.getenv("PRESIGNED_URL_EXPIRES", "900"))

HTTP_TIMEOUT_SECONDS = int(os.getenv("HTTP_TIMEOUT_SECONDS", "30"))
HTTP_MAX_RETRIES = int(os.getenv("HTTP_MAX_RETRIES", "3"))

SIMULATE = os.getenv("SIMULATE", "false").lower() == "true"
ALLOW_FAKE_SIGNATURE_IN_SIMULATE = os.getenv(
    "ALLOW_FAKE_SIGNATURE_IN_SIMULATE", "true"
).lower() == "true"

# Se true, pós-assinatura judicial chama exporter automaticamente.
AUTO_NOTIFY_JUDICIAL_EXPORTER = os.getenv(
    "AUTO_NOTIFY_JUDICIAL_EXPORTER", "true"
).lower() == "true"


# ===========================================================================
# LOGGING / AWS
# ===========================================================================

logger = logging.getLogger("TOOL_ICPBrasil_Signer_v3")
logger.setLevel(LOG_LEVEL)

session = boto3.session.Session(region_name=AWS_REGION)
s3 = session.client("s3")
dynamodb = session.resource("dynamodb")
events = session.client("events")
secretsmanager = session.client("secretsmanager")


# ===========================================================================
# MODELOS
# ===========================================================================

@dataclass
class SigningContext:
    tenant_id: str
    case_id: str
    document_id: str

    process_type: str
    subtype: Optional[str]

    source_bucket: str
    source_key: str
    source_version_id: Optional[str]

    content_type: str
    signature_format: str
    signature_policy: str

    signer_id: str
    signer_name: Optional[str]
    signer_certificate_ref: Optional[str]

    signer_roles: List[str]
    approvals: List[Dict[str, Any]]

    human_decision_id: Optional[str]
    hitl_authorized: bool

    correlation_id: Optional[str]
    workflow_arn: Optional[str]
    agent_trace: Optional[Any]
    event_version: Optional[str]

    timestamp_required: bool
    reason: Optional[str]

    notify_exporter: bool = True


@dataclass
class AuthorityRule:
    require_hitl: bool
    allow_auto_sign: bool
    required_roles: List[str]
    min_approval_count: int
    forced_signature_format: Optional[str]
    forced_signature_policy: Optional[str]
    forced_timestamp_required: Optional[bool]


# ===========================================================================
# HELPERS
# ===========================================================================

def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def new_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex}"


def sha256_bytes(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def normalize_format(value: Optional[str]) -> str:
    value = (value or DEFAULT_SIGNATURE_FORMAT).strip().upper()

    aliases = {
        "PADES": "PAdES",
        "CADES": "CAdES",
        "XADES": "XAdES",
    }

    if value not in aliases:
        raise ValueError(
            f"SignatureFormat inválido: {value}. "
            "Suportados: PAdES, CAdES, XAdES."
        )

    return aliases[value]


def detect_content_type(key: str, explicit: Optional[str]) -> str:
    if explicit:
        return explicit

    detected, _ = mimetypes.guess_type(key)
    return detected or "application/octet-stream"


def infer_signature_format(
    content_type: str,
    explicit_format: Optional[str]
) -> str:
    if explicit_format:
        return normalize_format(explicit_format)

    lower = content_type.lower()

    if lower == "application/pdf":
        return "PAdES"

    if lower in ("application/xml", "text/xml") or lower.endswith("+xml"):
        return "XAdES"

    return "CAdES"


def validate_format_content_type(
    signature_format: str,
    content_type: str
) -> None:
    lower = content_type.lower()

    if signature_format == "PAdES" and lower != "application/pdf":
        raise ValueError("PAdES somente pode ser usado para PDF.")

    if signature_format == "XAdES":
        if not (
            lower in ("application/xml", "text/xml")
            or lower.endswith("+xml")
        ):
            raise ValueError("XAdES requer documento XML.")


def internal_headers() -> Dict[str, str]:
    headers = {"Content-Type": "application/json"}

    if IABS_INTERNAL_API_KEY:
        headers["x-api-key"] = IABS_INTERNAL_API_KEY

    if IABS_INTERNAL_BEARER_TOKEN:
        headers["Authorization"] = f"Bearer {IABS_INTERNAL_BEARER_TOKEN}"

    return headers


# ===========================================================================
# 2STE / NORMALIZAÇÃO
# ===========================================================================

def sanitize_2ste_event(event: Dict[str, Any]) -> SigningContext:
    payload = event.get("payload") or event

    tenant_id = payload.get("TenantID")
    case_id = payload.get("CaseID")
    document_id = payload.get("DocumentID")

    if not tenant_id:
        raise ValueError("TenantID obrigatório.")

    if not case_id:
        raise ValueError("CaseID obrigatório.")

    if not document_id:
        raise ValueError("DocumentID obrigatório.")

    raw_s3 = (
        payload.get("SourceS3URI")
        or payload.get("S3URI")
        or payload.get("S3Key")
        or payload.get("SourceS3Key")
    )

    source_bucket = payload.get("SourceBucket")
    source_key = payload.get("SourceS3Key")

    if raw_s3 and isinstance(raw_s3, str) and raw_s3.startswith("s3://"):
        without_scheme = raw_s3[5:]
        parts = without_scheme.split("/", 1)

        if len(parts) != 2:
            raise ValueError("S3URI inválido.")

        source_bucket = parts[0]
        source_key = parts[1]

    elif raw_s3 and not source_key:
        source_key = raw_s3

    if not source_bucket:
        source_bucket = payload.get("Bucket", SIGNED_DOCUMENT_BUCKET)

    if not source_key:
        raise ValueError("S3Key/SourceS3Key/SourceS3URI obrigatório.")

    content_type = detect_content_type(
        source_key,
        payload.get("ContentType")
    )

    signature_format = infer_signature_format(
        content_type,
        payload.get("SignatureFormat")
    )

    signer_id = payload.get("SignerID") or payload.get("UserID")

    if not signer_id:
        raise ValueError("SignerID ou UserID obrigatório.")

    signer_roles = payload.get("SignerRoles") or []

    if isinstance(signer_roles, str):
        signer_roles = [signer_roles]

    approvals = payload.get("Approvals") or []

    hitl_authorized = bool(
        payload.get("HITLAuthorized")
        or payload.get("HumanAuthorized")
        or payload.get("SignatureAuthorized")
    )

    ctx = SigningContext(
        tenant_id=tenant_id,
        case_id=case_id,
        document_id=document_id,

        process_type=payload.get("ProcessType", "Unknown"),
        subtype=payload.get("SubType"),

        source_bucket=source_bucket,
        source_key=source_key,
        source_version_id=payload.get("SourceVersionId"),

        content_type=content_type,
        signature_format=signature_format,
        signature_policy=payload.get(
            "SignaturePolicy",
            DEFAULT_SIGNATURE_POLICY
        ),

        signer_id=signer_id,
        signer_name=payload.get("SignerName"),
        signer_certificate_ref=(
            payload.get("CertificateRef")
            or payload.get("CertificateID")
        ),

        signer_roles=signer_roles,
        approvals=approvals,

        human_decision_id=payload.get("HumanDecisionID"),
        hitl_authorized=hitl_authorized,

        correlation_id=payload.get("CorrelationID"),
        workflow_arn=payload.get("WorkflowARN"),
        agent_trace=payload.get("AgentTrace"),
        event_version=payload.get("Version"),

        timestamp_required=bool(
            payload.get("TimestampRequired", True)
        ),

        reason=payload.get("SignatureReason"),

        notify_exporter=bool(
            payload.get("NotifyExporter", True)
        )
    )

    validate_format_content_type(
        ctx.signature_format,
        ctx.content_type
    )

    return ctx


# ===========================================================================
# POLICY RESOLVER MULTITENANT
# ===========================================================================

def resolve_multitenant_policy(
    ctx: SigningContext
) -> Dict[str, Any]:
    """
    Busca política vigente em IABS_SigningPolicies.

    PK:
        TENANT#<TenantID>

    SK sugerido:
        POLICY#<ProcessType>#<SubType|*>#<Format>#<Version>

    Campos:
        Active
        EffectiveFrom
        EffectiveTo
        SignaturePolicy
        SignatureFormat
        TimestampRequired
        PolicyOID
        PolicyVersion
        ProviderProfile
    """

    if ctx.signature_policy != "AUTO":
        return {
            "source": "event",
            "SignaturePolicy": ctx.signature_policy,
            "SignatureFormat": ctx.signature_format,
            "TimestampRequired": ctx.timestamp_required
        }

    table = dynamodb.Table(SIGNING_POLICY_TABLE)

    response = table.query(
        KeyConditionExpression="PK = :pk",
        ExpressionAttributeValues={
            ":pk": f"TENANT#{ctx.tenant_id}"
        }
    )

    now = now_iso()
    candidates = []

    for item in response.get("Items", []):
        if not item.get("Active", True):
            continue

        if item.get("ProcessType") not in (
            ctx.process_type,
            "*",
            None
        ):
            continue

        if item.get("SubType") not in (
            ctx.subtype,
            "*",
            None
        ):
            continue

        if item.get("SignatureFormat") not in (
            ctx.signature_format,
            "*",
            None
        ):
            continue

        effective_from = item.get("EffectiveFrom")
        effective_to = item.get("EffectiveTo")

        if effective_from and now < effective_from:
            continue

        if effective_to and now > effective_to:
            continue

        candidates.append(item)

    if not candidates:
        return {
            "source": "default",
            "SignaturePolicy": DEFAULT_SIGNATURE_POLICY,
            "SignatureFormat": ctx.signature_format,
            "TimestampRequired": ctx.timestamp_required
        }

    # Prioriza maior PolicyPriority e versão.
    candidates.sort(
        key=lambda x: (
            int(x.get("PolicyPriority", 0)),
            str(x.get("PolicyVersion", ""))
        ),
        reverse=True
    )

    selected = candidates[0]

    return {
        "source": "dynamodb",
        "PolicyID": selected.get("PolicyID"),
        "PolicyVersion": selected.get("PolicyVersion"),
        "PolicyOID": selected.get("PolicyOID"),
        "SignaturePolicy": selected.get(
            "SignaturePolicy",
            DEFAULT_SIGNATURE_POLICY
        ),
        "SignatureFormat": selected.get(
            "SignatureFormat",
            ctx.signature_format
        ),
        "TimestampRequired": bool(
            selected.get(
                "TimestampRequired",
                ctx.timestamp_required
            )
        ),
        "ProviderProfile": selected.get("ProviderProfile"),
        "Metadata": selected.get("Metadata", {})
    }


# ===========================================================================
# ALÇADA MULTITENANT
# ===========================================================================

def resolve_authority_rule(
    ctx: SigningContext
) -> AuthorityRule:
    """
    Busca regra de alçada em IABS_SigningAuthorityRules.

    PK:
        TENANT#<TenantID>

    Cada item pode ter:
        ProcessType
        SubType
        RequireHITL
        AllowAutoSign
        RequiredRoles[]
        MinApprovalCount
        SignatureFormat
        SignaturePolicy
        TimestampRequired
        Priority
        Active
    """

    table = dynamodb.Table(SIGNING_AUTHORITY_TABLE)

    response = table.query(
        KeyConditionExpression="PK = :pk",
        ExpressionAttributeValues={
            ":pk": f"TENANT#{ctx.tenant_id}"
        }
    )

    candidates = []

    for item in response.get("Items", []):
        if not item.get("Active", True):
            continue

        if item.get("ProcessType") not in (
            ctx.process_type,
            "*",
            None
        ):
            continue

        if item.get("SubType") not in (
            ctx.subtype,
            "*",
            None
        ):
            continue

        candidates.append(item)

    if not candidates:
        return AuthorityRule(
            require_hitl=REQUIRE_HITL_AUTHORIZATION,
            allow_auto_sign=False,
            required_roles=[],
            min_approval_count=1 if REQUIRE_HITL_AUTHORIZATION else 0,
            forced_signature_format=None,
            forced_signature_policy=None,
            forced_timestamp_required=None
        )

    candidates.sort(
        key=lambda x: int(x.get("Priority", 0)),
        reverse=True
    )

    selected = candidates[0]

    return AuthorityRule(
        require_hitl=bool(
            selected.get(
                "RequireHITL",
                REQUIRE_HITL_AUTHORIZATION
            )
        ),
        allow_auto_sign=bool(
            selected.get("AllowAutoSign", False)
        ),
        required_roles=selected.get("RequiredRoles") or [],
        min_approval_count=int(
            selected.get("MinApprovalCount", 1)
        ),
        forced_signature_format=selected.get("SignatureFormat"),
        forced_signature_policy=selected.get("SignaturePolicy"),
        forced_timestamp_required=(
            bool(selected["TimestampRequired"])
            if "TimestampRequired" in selected
            else None
        )
    )


def apply_authority_rule(
    ctx: SigningContext,
    rule: AuthorityRule
) -> None:
    """
    Aplica e valida regra de alçada.
    """

    if rule.forced_signature_format:
        ctx.signature_format = normalize_format(
            rule.forced_signature_format
        )

    if rule.forced_signature_policy:
        ctx.signature_policy = rule.forced_signature_policy

    if rule.forced_timestamp_required is not None:
        ctx.timestamp_required = rule.forced_timestamp_required

    validate_format_content_type(
        ctx.signature_format,
        ctx.content_type
    )

    # Se auto-sign é permitido, não exige HITL.
    if rule.allow_auto_sign:
        return

    if rule.require_hitl and not ctx.hitl_authorized:
        raise PermissionError("HITL_REQUIRED")

    if rule.require_hitl and not ctx.human_decision_id:
        raise PermissionError("HUMAN_DECISION_ID_REQUIRED")

    if rule.required_roles:
        if not set(rule.required_roles).intersection(set(ctx.signer_roles)):
            raise PermissionError("SIGNER_ROLE_NOT_AUTHORIZED")

    valid_approvals = [
        a for a in ctx.approvals
        if a.get("Approved") is True
    ]

    # HumanDecisionID conta como uma aprovação humana primária.
    approval_count = len(valid_approvals)

    if ctx.hitl_authorized and ctx.human_decision_id:
        approval_count += 1

    if approval_count < rule.min_approval_count:
        raise PermissionError(
            f"INSUFFICIENT_APPROVALS:{approval_count}/{rule.min_approval_count}"
        )


# ===========================================================================
# HITL DIRETO
# ===========================================================================

def create_hitl_task(
    ctx: SigningContext,
    reason: str,
    authority_rule: AuthorityRule
) -> Dict[str, Any]:
    """
    Cria tarefa no TOOL_HITL_v4 via HTTP.
    """

    payload = {
        "TenantID": ctx.tenant_id,
        "CaseID": ctx.case_id,
        "DocumentID": ctx.document_id,
        "ProcessType": ctx.process_type,
        "SubType": ctx.subtype,

        "Reason": reason,

        "DecisionAI": None,
        "DecisionReal": None,

        "ModelKey": "ICPBRASIL-SIGNING-GOVERNANCE",
        "Score": 0.0,

        "Metadata": {
            "SourceS3URI": f"s3://{ctx.source_bucket}/{ctx.source_key}",
            "SignerID": ctx.signer_id,
            "SignerRoles": ctx.signer_roles,
            "RequiredRoles": authority_rule.required_roles,
            "MinApprovalCount": authority_rule.min_approval_count,
            "SignatureFormat": ctx.signature_format,
            "SignaturePolicy": ctx.signature_policy,
            "CorrelationID": ctx.correlation_id
        }
    }

    if SIMULATE:
        return {
            "status": "ok",
            "simulate": True,
            "task": {
                "TaskPK": new_id("TASK"),
                "AuditID": new_id("AUD")
            }
        }

    if not HITL_API_URL:
        return {
            "status": "not_configured",
            "reason": reason
        }

    return http_post_retry(
        f"{HITL_API_URL}/hitl/create",
        payload,
        internal_headers()
    )


# ===========================================================================
# DOCUMENTO / PRESIGNED URL
# ===========================================================================

def head_source_document(
    ctx: SigningContext
) -> Dict[str, Any]:
    kwargs = {
        "Bucket": ctx.source_bucket,
        "Key": ctx.source_key
    }

    if ctx.source_version_id:
        kwargs["VersionId"] = ctx.source_version_id

    response = s3.head_object(**kwargs)

    return {
        "ContentLength": response.get("ContentLength", 0),
        "ContentType": response.get("ContentType"),
        "ETag": response.get("ETag"),
        "VersionId": response.get("VersionId"),
        "LastModified": (
            response.get("LastModified").isoformat()
            if response.get("LastModified")
            else None
        )
    }


def read_source_document(
    ctx: SigningContext
) -> Tuple[bytes, Dict[str, Any]]:
    kwargs = {
        "Bucket": ctx.source_bucket,
        "Key": ctx.source_key
    }

    if ctx.source_version_id:
        kwargs["VersionId"] = ctx.source_version_id

    response = s3.get_object(**kwargs)
    content = response["Body"].read()

    metadata = {
        "ETag": response.get("ETag"),
        "VersionId": response.get("VersionId"),
        "ContentLength": response.get("ContentLength"),
        "ContentType": response.get("ContentType"),
        "LastModified": (
            response.get("LastModified").isoformat()
            if response.get("LastModified")
            else None
        )
    }

    return content, metadata


def generate_source_presigned_url(
    ctx: SigningContext
) -> str:
    params = {
        "Bucket": ctx.source_bucket,
        "Key": ctx.source_key
    }

    if ctx.source_version_id:
        params["VersionId"] = ctx.source_version_id

    return s3.generate_presigned_url(
        ClientMethod="get_object",
        Params=params,
        ExpiresIn=PRESIGNED_URL_EXPIRES
    )


def generate_signed_upload_presigned_url(
    ctx: SigningContext,
    operation_id: str
) -> Tuple[str, str]:
    extension = (
        ".pdf"
        if ctx.signature_format == "PAdES"
        else ".xml"
        if ctx.signature_format == "XAdES"
        else ".bin"
    )

    key = (
        f"icpbrasil/{ctx.tenant_id}/{ctx.case_id}/"
        f"{ctx.document_id}/{operation_id}/signed{extension}"
    )

    url = s3.generate_presigned_url(
        ClientMethod="put_object",
        Params={
            "Bucket": SIGNED_DOCUMENT_BUCKET,
            "Key": key,
            "ContentType": ctx.content_type
        },
        ExpiresIn=PRESIGNED_URL_EXPIRES
    )

    return url, key


# ===========================================================================
# IDEMPOTÊNCIA
# ===========================================================================

def build_idempotency_key(
    ctx: SigningContext,
    source_fingerprint: str
) -> str:
    canonical = "|".join([
        ctx.tenant_id,
        ctx.case_id,
        ctx.document_id,
        source_fingerprint,
        ctx.signature_format,
        ctx.signature_policy,
        ctx.signer_id,
        ctx.signer_certificate_ref or "",
    ])

    return hashlib.sha256(
        canonical.encode("utf-8")
    ).hexdigest()


def reserve_operation(
    ctx: SigningContext,
    operation_id: str,
    idempotency_key: str,
    source_sha256: str
) -> Tuple[bool, Optional[Dict[str, Any]]]:
    table = dynamodb.Table(SIGNING_TABLE)

    item = {
        "PK": f"TENANT#{ctx.tenant_id}",
        "SK": f"SIGN#{idempotency_key}",

        "OperationID": operation_id,
        "IdempotencyKey": idempotency_key,

        "TenantID": ctx.tenant_id,
        "CaseID": ctx.case_id,
        "DocumentID": ctx.document_id,

        "ProcessType": ctx.process_type,
        "SubType": ctx.subtype,

        "SourceSHA256": source_sha256,

        "SignatureFormat": ctx.signature_format,
        "SignaturePolicy": ctx.signature_policy,

        "SignerID": ctx.signer_id,
        "CertificateRef": ctx.signer_certificate_ref,

        "Status": "RESERVED",
        "CreatedAt": now_iso(),
        "CorrelationID": ctx.correlation_id
    }

    try:
        table.put_item(
            Item=item,
            ConditionExpression=(
                "attribute_not_exists(PK) AND "
                "attribute_not_exists(SK)"
            )
        )
        return True, None

    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            existing = table.get_item(
                Key={
                    "PK": item["PK"],
                    "SK": item["SK"]
                },
                ConsistentRead=True
            ).get("Item")

            return False, existing

        raise


def update_operation(
    ctx: SigningContext,
    idempotency_key: str,
    status: str,
    fields: Dict[str, Any]
) -> None:
    table = dynamodb.Table(SIGNING_TABLE)

    names = {"#status": "Status"}
    values = {
        ":status": status,
        ":updated": now_iso()
    }

    assignments = [
        "#status = :status",
        "UpdatedAt = :updated"
    ]

    for index, (key, value) in enumerate(fields.items(), start=1):
        name_key = f"#f{index}"
        value_key = f":v{index}"

        names[name_key] = key
        values[value_key] = value
        assignments.append(f"{name_key} = {value_key}")

    table.update_item(
        Key={
            "PK": f"TENANT#{ctx.tenant_id}",
            "SK": f"SIGN#{idempotency_key}"
        },
        UpdateExpression="SET " + ", ".join(assignments),
        ExpressionAttributeNames=names,
        ExpressionAttributeValues=values
    )


# ===========================================================================
# PROVIDER / HTTP
# ===========================================================================

_provider_secret_cache: Optional[Dict[str, Any]] = None


def get_signing_provider_secret() -> Dict[str, Any]:
    global _provider_secret_cache

    if _provider_secret_cache is not None:
        return _provider_secret_cache

    if not SIGNING_PROVIDER_SECRET_ID:
        _provider_secret_cache = {}
        return _provider_secret_cache

    response = secretsmanager.get_secret_value(
        SecretId=SIGNING_PROVIDER_SECRET_ID
    )

    _provider_secret_cache = json.loads(
        response.get("SecretString", "{}")
    )

    return _provider_secret_cache


def provider_headers() -> Dict[str, str]:
    secret = get_signing_provider_secret()

    headers = {"Content-Type": "application/json"}

    if secret.get("api_key"):
        headers["x-api-key"] = secret["api_key"]

    if secret.get("bearer_token"):
        headers["Authorization"] = f"Bearer {secret['bearer_token']}"

    return headers


def http_post_retry(
    url: str,
    payload: Dict[str, Any],
    headers: Dict[str, str]
) -> Dict[str, Any]:
    if requests is None:
        raise RuntimeError("Biblioteca requests não disponível.")

    last_error: Optional[Exception] = None

    for attempt in range(1, HTTP_MAX_RETRIES + 1):
        try:
            response = requests.post(
                url,
                json=payload,
                headers=headers,
                timeout=HTTP_TIMEOUT_SECONDS
            )

            if 200 <= response.status_code < 300:
                if not response.content:
                    return {}

                return response.json()

            if 400 <= response.status_code < 500 and response.status_code != 429:
                raise RuntimeError(
                    f"HTTP {response.status_code}: {response.text[:500]}"
                )

            last_error = RuntimeError(
                f"HTTP {response.status_code}"
            )

        except Exception as exc:
            last_error = exc

        if attempt < HTTP_MAX_RETRIES:
            time.sleep(min(2 ** (attempt - 1), 5))

    raise RuntimeError(
        f"Falha HTTP após retries: {last_error}"
    )


def validate_certificate(
    ctx: SigningContext
) -> Dict[str, Any]:
    if SIMULATE:
        return {
            "valid": True,
            "simulated": True,
            "certificate_subject": ctx.signer_name or ctx.signer_id,
            "serial_number": "SIMULATED",
            "issuer": "SIMULATED-ICP-BRASIL",
            "chain_valid": True,
            "revocation_status": "good"
        }

    if not SIGNING_PROVIDER_URL:
        raise RuntimeError("SIGNING_PROVIDER_URL não configurado.")

    response = http_post_retry(
        f"{SIGNING_PROVIDER_URL}/certificates/validate",
        {
            "TenantID": ctx.tenant_id,
            "SignerID": ctx.signer_id,
            "CertificateRef": ctx.signer_certificate_ref,
            "SignatureFormat": ctx.signature_format,
            "SignaturePolicy": ctx.signature_policy
        },
        provider_headers()
    )

    if not response.get("valid"):
        raise PermissionError(
            "Certificado não aprovado pelo signing provider."
        )

    return response


# ===========================================================================
# ASSINATURA
# ===========================================================================

def simulate_signature(
    document: Optional[bytes],
    ctx: SigningContext,
    source_sha256: str
) -> Dict[str, Any]:
    if not ALLOW_FAKE_SIGNATURE_IN_SIMULATE:
        raise RuntimeError("Fake signature desabilitada.")

    evidence = {
        "SIMULATION_ONLY": True,
        "warning": "NÃO é assinatura ICP-Brasil.",
        "TenantID": ctx.tenant_id,
        "CaseID": ctx.case_id,
        "DocumentID": ctx.document_id,
        "SignerID": ctx.signer_id,
        "SourceSHA256": source_sha256,
        "SignatureFormat": ctx.signature_format,
        "SignaturePolicy": ctx.signature_policy,
        "Timestamp": now_iso()
    }

    return {
        "signed_document_bytes": document or b"",
        "signature_bytes": json.dumps(
            evidence,
            ensure_ascii=False
        ).encode("utf-8"),
        "signed_document_s3_key": None,
        "provider": "SIMULATE",
        "provider_transaction_id": new_id("SIMSIGN"),
        "timestamp_token": None,
        "certificate_info": {"simulated": True},
        "conformance": {"simulated": True}
    }


def call_signing_provider(
    document: Optional[bytes],
    ctx: SigningContext,
    source_sha256: str,
    policy: Dict[str, Any],
    source_presigned_url: Optional[str],
    signed_upload_url: Optional[str],
    signed_upload_key: Optional[str]
) -> Dict[str, Any]:
    if SIMULATE:
        return simulate_signature(
            document,
            ctx,
            source_sha256
        )

    if not SIGNING_PROVIDER_URL:
        raise RuntimeError("SIGNING_PROVIDER_URL não configurado.")

    payload = {
        "TenantID": ctx.tenant_id,
        "CaseID": ctx.case_id,
        "DocumentID": ctx.document_id,

        "ProcessType": ctx.process_type,
        "SubType": ctx.subtype,

        "SignerID": ctx.signer_id,
        "SignerName": ctx.signer_name,
        "SignerRoles": ctx.signer_roles,
        "CertificateRef": ctx.signer_certificate_ref,

        "Format": ctx.signature_format,
        "Policy": policy,
        "ContentType": ctx.content_type,

        "DocumentSHA256": source_sha256,
        "TimestampRequired": ctx.timestamp_required,

        "SignatureReason": ctx.reason,

        "HumanDecisionID": ctx.human_decision_id,
        "Approvals": ctx.approvals,

        "CorrelationID": ctx.correlation_id
    }

    if document is not None and len(document) <= INLINE_MAX_BYTES:
        payload["DocumentTransferMode"] = "INLINE"
        payload["DocumentBase64"] = base64.b64encode(
            document
        ).decode("ascii")

    else:
        payload["DocumentTransferMode"] = "PRESIGNED_S3"
        payload["SourceDownloadURL"] = source_presigned_url
        payload["SignedUploadURL"] = signed_upload_url
        payload["SignedUploadS3Key"] = signed_upload_key

    response = http_post_retry(
        f"{SIGNING_PROVIDER_URL}/sign",
        payload,
        provider_headers()
    )

    if response.get("status") not in (
        "SIGNED",
        "SUCCESS",
        "OK"
    ):
        raise RuntimeError(
            "Signing provider não confirmou assinatura."
        )

    signed_document_bytes = None
    signature_bytes = None
    provider_signed_s3_key = None

    if response.get("signed_document_base64"):
        signed_document_bytes = base64.b64decode(
            response["signed_document_base64"]
        )

    if response.get("signature_base64"):
        signature_bytes = base64.b64decode(
            response["signature_base64"]
        )

    if response.get("signed_document_s3_key"):
        provider_signed_s3_key = response["signed_document_s3_key"]

    elif response.get("signed_upload_completed") is True:
        provider_signed_s3_key = signed_upload_key

    if ctx.signature_format in ("PAdES", "XAdES"):
        if signed_document_bytes is None and not provider_signed_s3_key:
            raise RuntimeError(
                f"Provider não devolveu documento final para {ctx.signature_format}."
            )

    if ctx.signature_format == "CAdES":
        if (
            signed_document_bytes is None
            and signature_bytes is None
            and not provider_signed_s3_key
        ):
            raise RuntimeError(
                "Provider não devolveu assinatura CAdES."
            )

    return {
        "signed_document_bytes": signed_document_bytes,
        "signature_bytes": signature_bytes,
        "signed_document_s3_key": provider_signed_s3_key,
        "provider": response.get("provider"),
        "provider_transaction_id": response.get("provider_transaction_id"),
        "timestamp_token": response.get("timestamp_token"),
        "certificate_info": response.get("certificate_info", {}),
        "conformance": response.get("conformance", {})
    }


# ===========================================================================
# VERIFICAÇÃO
# ===========================================================================

def verify_signature(
    ctx: SigningContext,
    signed_document: Optional[bytes],
    signature_bytes: Optional[bytes],
    signed_document_s3_key: Optional[str],
    source_sha256: str
) -> Dict[str, Any]:
    if SIMULATE:
        return {
            "valid": True,
            "simulated": True,
            "warning": "Verificação simulada."
        }

    if not SIGNATURE_VERIFY_URL:
        return {
            "valid": None,
            "verification_mode": "not_configured"
        }

    payload = {
        "TenantID": ctx.tenant_id,
        "CaseID": ctx.case_id,
        "DocumentID": ctx.document_id,
        "Format": ctx.signature_format,
        "Policy": ctx.signature_policy,
        "OriginalSHA256": source_sha256
    }

    if signed_document is not None:
        payload["SignedDocumentBase64"] = base64.b64encode(
            signed_document
        ).decode("ascii")

    if signature_bytes is not None:
        payload["SignatureBase64"] = base64.b64encode(
            signature_bytes
        ).decode("ascii")

    if signed_document_s3_key:
        payload["SignedDocumentS3URI"] = (
            f"s3://{SIGNED_DOCUMENT_BUCKET}/{signed_document_s3_key}"
        )

    return http_post_retry(
        SIGNATURE_VERIFY_URL,
        payload,
        provider_headers()
    )


# ===========================================================================
# S3 / OBJECT LOCK
# ===========================================================================

def object_lock_args() -> Dict[str, Any]:
    if not OBJECT_LOCK_MODE or OBJECT_LOCK_RETAIN_DAYS <= 0:
        return {}

    retain_until = datetime.fromtimestamp(
        time.time() + OBJECT_LOCK_RETAIN_DAYS * 86400,
        tz=timezone.utc
    )

    return {
        "ObjectLockMode": OBJECT_LOCK_MODE,
        "ObjectLockRetainUntilDate": retain_until
    }


def store_artifact(
    key: str,
    body: bytes,
    content_type: str,
    metadata: Optional[Dict[str, str]] = None
) -> Dict[str, Any]:
    kwargs: Dict[str, Any] = {
        "Bucket": SIGNED_DOCUMENT_BUCKET,
        "Key": key,
        "Body": body,
        "ContentType": content_type,
        "Metadata": metadata or {}
    }

    kwargs.update(object_lock_args())

    response = s3.put_object(**kwargs)

    return {
        "Bucket": SIGNED_DOCUMENT_BUCKET,
        "Key": key,
        "VersionId": response.get("VersionId"),
        "ETag": response.get("ETag"),
        "S3URI": f"s3://{SIGNED_DOCUMENT_BUCKET}/{key}"
    }


def describe_existing_signed_artifact(
    key: str
) -> Dict[str, Any]:
    response = s3.head_object(
        Bucket=SIGNED_DOCUMENT_BUCKET,
        Key=key
    )

    return {
        "Bucket": SIGNED_DOCUMENT_BUCKET,
        "Key": key,
        "VersionId": response.get("VersionId"),
        "ETag": response.get("ETag"),
        "S3URI": f"s3://{SIGNED_DOCUMENT_BUCKET}/{key}"
    }


# ===========================================================================
# AUDITORIA / EVENTBRIDGE
# ===========================================================================

def audit_log(
    ctx: SigningContext,
    operation_id: str,
    action: str,
    status: str,
    details: Dict[str, Any]
) -> None:
    try:
        table = dynamodb.Table(AUDIT_TABLE)

        audit_id = new_id("AUD")

        table.put_item(
            Item={
                "PK": f"AUDIT#{ctx.tenant_id}#{ctx.case_id}",
                "SK": f"{now_iso()}#{audit_id}",

                "AuditID": audit_id,
                "OperationID": operation_id,

                "TenantID": ctx.tenant_id,
                "CaseID": ctx.case_id,
                "DocumentID": ctx.document_id,

                "Action": action,
                "Status": status,

                "SignerID": ctx.signer_id,
                "HumanDecisionID": ctx.human_decision_id,

                "SignatureFormat": ctx.signature_format,
                "SignaturePolicy": ctx.signature_policy,

                "CorrelationID": ctx.correlation_id,
                "WorkflowARN": ctx.workflow_arn,
                "Version": ctx.event_version,

                "Timestamp": now_iso(),

                "Details": json.dumps(
                    details,
                    ensure_ascii=False,
                    default=str
                )
            }
        )

    except Exception:
        logger.exception("Falha ao gravar auditoria.")


def publish_event(
    detail_type: str,
    ctx: SigningContext,
    detail: Dict[str, Any]
) -> None:
    payload = {
        "TenantID": ctx.tenant_id,
        "CaseID": ctx.case_id,
        "DocumentID": ctx.document_id,
        "ProcessType": ctx.process_type,
        "SubType": ctx.subtype,
        "CorrelationID": ctx.correlation_id,
        **detail
    }

    try:
        events.put_events(
            Entries=[
                {
                    "Source": "iabs.icpbrasil.signer",
                    "DetailType": detail_type,
                    "Detail": json.dumps(
                        payload,
                        ensure_ascii=False,
                        default=str
                    ),
                    "EventBusName": EVENT_BUS_NAME
                }
            ]
        )

    except Exception:
        logger.exception("Falha EventBridge.")


# ===========================================================================
# EXPORTER DIRETO
# ===========================================================================

def notify_judicial_exporter(
    ctx: SigningContext,
    signing_result: Dict[str, Any]
) -> Dict[str, Any]:
    """
    Notifica TOOL_Judicial_Decision_Exporter_v4 via HTTP.

    Recomenda-se endpoint dedicado, por exemplo:
        POST /judicial/exporter/signed
    """

    if not AUTO_NOTIFY_JUDICIAL_EXPORTER:
        return {"status": "disabled"}

    if not ctx.notify_exporter:
        return {"status": "disabled_by_event"}

    if ctx.process_type.lower() not in (
        "judicial",
        "previdenciario",
        "previdenciário"
    ):
        return {"status": "not_applicable"}

    if SIMULATE:
        return {
            "status": "ok",
            "simulate": True
        }

    if not JUDICIAL_EXPORTER_API_URL:
        return {
            "status": "not_configured"
        }

    payload = {
        "TenantID": ctx.tenant_id,
        "CaseID": ctx.case_id,
        "DocumentID": ctx.document_id,
        "ProcessType": ctx.process_type,
        "SubType": ctx.subtype,

        "SignedDocument": signing_result.get("SignedDocument"),
        "SignatureArtifact": signing_result.get("SignatureArtifact"),
        "EvidenceArtifact": signing_result.get("EvidenceArtifact"),

        "SourceSHA256": signing_result.get("SourceSHA256"),
        "SignedSHA256": signing_result.get("SignedSHA256"),

        "SignatureFormat": signing_result.get("SignatureFormat"),
        "SignaturePolicy": signing_result.get("SignaturePolicy"),

        "Verification": signing_result.get("Verification"),

        "HumanDecisionID": ctx.human_decision_id,

        "CorrelationID": ctx.correlation_id,

        "SigningOperationID": signing_result.get("OperationID")
    }

    return http_post_retry(
        f"{JUDICIAL_EXPORTER_API_URL}/judicial/exporter/signed",
        payload,
        internal_headers()
    )


# ===========================================================================
# CORE POR DOCUMENTO
# ===========================================================================

def sign_one_document(
    event: Dict[str, Any]
) -> Dict[str, Any]:
    ctx = sanitize_2ste_event(event)

    operation_id = new_id("SIGN")

    audit_log(
        ctx,
        operation_id,
        "SIGN_REQUESTED",
        "STARTED",
        {}
    )

    # ---------------------------------------------------------------
    # 1. Alçada.
    # ---------------------------------------------------------------

    authority_rule = resolve_authority_rule(ctx)

    try:
        apply_authority_rule(
            ctx,
            authority_rule
        )

    except PermissionError as exc:
        reason = str(exc)

        hitl = create_hitl_task(
            ctx,
            reason,
            authority_rule
        )

        audit_log(
            ctx,
            operation_id,
            "SIGN_BLOCKED_BY_AUTHORITY",
            "HITL_REQUIRED",
            {
                "Reason": reason,
                "AuthorityRule": asdict(authority_rule),
                "HITL": hitl
            }
        )

        return {
            "status": "hitl_required",
            "OperationID": operation_id,

            "TenantID": ctx.tenant_id,
            "CaseID": ctx.case_id,
            "DocumentID": ctx.document_id,

            "Reason": reason,
            "AuthorityRule": asdict(authority_rule),
            "HITL": hitl,

            "Timestamp": now_iso()
        }

    # ---------------------------------------------------------------
    # 2. Policy resolver.
    # ---------------------------------------------------------------

    policy = resolve_multitenant_policy(ctx)

    if policy.get("SignatureFormat") not in (
        None,
        "*"
    ):
        ctx.signature_format = normalize_format(
            policy["SignatureFormat"]
        )

    if policy.get("SignaturePolicy") not in (
        None,
        "AUTO"
    ):
        ctx.signature_policy = policy["SignaturePolicy"]

    if "TimestampRequired" in policy:
        ctx.timestamp_required = bool(
            policy["TimestampRequired"]
        )

    validate_format_content_type(
        ctx.signature_format,
        ctx.content_type
    )

    # ---------------------------------------------------------------
    # 3. Metadata do arquivo.
    # ---------------------------------------------------------------

    source_meta = head_source_document(ctx)
    content_length = int(source_meta.get("ContentLength") or 0)

    document_bytes: Optional[bytes] = None
    source_presigned_url: Optional[str] = None
    signed_upload_url: Optional[str] = None
    signed_upload_key: Optional[str] = None

    # ---------------------------------------------------------------
    # 4. Pequeno: inline.
    # ---------------------------------------------------------------

    if content_length <= INLINE_MAX_BYTES:
        document_bytes, full_meta = read_source_document(ctx)
        source_meta.update(full_meta)
        source_sha256 = sha256_bytes(document_bytes)

    # ---------------------------------------------------------------
    # 5. Grande: presigned S3.
    # ---------------------------------------------------------------

    else:
        # Para garantir hash real, fazemos streaming via get_object.
        # Não carregamos todo o arquivo em memória.
        kwargs = {
            "Bucket": ctx.source_bucket,
            "Key": ctx.source_key
        }

        if ctx.source_version_id:
            kwargs["VersionId"] = ctx.source_version_id

        obj = s3.get_object(**kwargs)
        hasher = hashlib.sha256()

        while True:
            chunk = obj["Body"].read(1024 * 1024)

            if not chunk:
                break

            hasher.update(chunk)

        source_sha256 = hasher.hexdigest()

        source_presigned_url = generate_source_presigned_url(ctx)

        signed_upload_url, signed_upload_key = (
            generate_signed_upload_presigned_url(
                ctx,
                operation_id
            )
        )

    # ---------------------------------------------------------------
    # 6. Idempotência.
    # ---------------------------------------------------------------

    idempotency_key = build_idempotency_key(
        ctx,
        source_sha256
    )

    reserved, existing = reserve_operation(
        ctx,
        operation_id,
        idempotency_key,
        source_sha256
    )

    if not reserved:
        if existing and existing.get("Status") == "SIGNED":
            return {
                "status": "ok",
                "IdempotentReplay": True,
                "OperationID": existing.get("OperationID"),

                "TenantID": ctx.tenant_id,
                "CaseID": ctx.case_id,
                "DocumentID": ctx.document_id,

                "SignedDocument": existing.get("SignedDocument"),
                "SignatureArtifact": existing.get("SignatureArtifact"),
                "EvidenceArtifact": existing.get("EvidenceArtifact"),
                "SignedSHA256": existing.get("SignedSHA256"),
                "Verification": existing.get("Verification"),

                "SignatureFormat": existing.get("SignatureFormat"),
                "SignaturePolicy": existing.get("SignaturePolicy")
            }

        return {
            "status": "in_progress",
            "IdempotentReplay": True,
            "OperationID": (
                existing.get("OperationID")
                if existing
                else None
            )
        }

    try:
        # -----------------------------------------------------------
        # 7. Certificado.
        # -----------------------------------------------------------

        certificate_info = validate_certificate(ctx)

        # -----------------------------------------------------------
        # 8. Assinatura.
        # -----------------------------------------------------------

        sign_result = call_signing_provider(
            document_bytes,
            ctx,
            source_sha256,
            policy,
            source_presigned_url,
            signed_upload_url,
            signed_upload_key
        )

        signed_document = sign_result.get("signed_document_bytes")
        signature_bytes = sign_result.get("signature_bytes")
        provider_signed_s3_key = sign_result.get("signed_document_s3_key")

        # -----------------------------------------------------------
        # 9. Persistência.
        # -----------------------------------------------------------

        base_prefix = (
            f"icpbrasil/{ctx.tenant_id}/{ctx.case_id}/"
            f"{ctx.document_id}/{operation_id}"
        )

        signed_artifact = None
        signature_artifact = None

        signed_sha256 = None

        if signed_document is not None:
            extension = (
                ".pdf"
                if ctx.signature_format == "PAdES"
                else ".xml"
                if ctx.signature_format == "XAdES"
                else ".bin"
            )

            signed_sha256 = sha256_bytes(
                signed_document
            )

            signed_artifact = store_artifact(
                f"{base_prefix}/signed{extension}",
                signed_document,
                ctx.content_type,
                metadata={
                    "tenantid": ctx.tenant_id,
                    "caseid": ctx.case_id,
                    "documentid": ctx.document_id,
                    "operationid": operation_id,
                    "signatureformat": ctx.signature_format
                }
            )

        elif provider_signed_s3_key:
            signed_artifact = describe_existing_signed_artifact(
                provider_signed_s3_key
            )

            # Calcula hash final via streaming.
            obj = s3.get_object(
                Bucket=SIGNED_DOCUMENT_BUCKET,
                Key=provider_signed_s3_key
            )

            hasher = hashlib.sha256()

            while True:
                chunk = obj["Body"].read(1024 * 1024)

                if not chunk:
                    break

                hasher.update(chunk)

            signed_sha256 = hasher.hexdigest()

        if signature_bytes is not None:
            signature_artifact = store_artifact(
                f"{base_prefix}/signature.p7s",
                signature_bytes,
                "application/pkcs7-signature",
                metadata={
                    "tenantid": ctx.tenant_id,
                    "caseid": ctx.case_id,
                    "documentid": ctx.document_id,
                    "operationid": operation_id
                }
            )

        # -----------------------------------------------------------
        # 10. Verificação.
        # -----------------------------------------------------------

        verification = verify_signature(
            ctx,
            signed_document,
            signature_bytes,
            provider_signed_s3_key,
            source_sha256
        )

        if verification.get("valid") is False:
            raise RuntimeError(
                "Verificação pós-assinatura falhou."
            )

        # -----------------------------------------------------------
        # 11. Evidência.
        # -----------------------------------------------------------

        evidence = {
            "OperationID": operation_id,

            "TenantID": ctx.tenant_id,
            "CaseID": ctx.case_id,
            "DocumentID": ctx.document_id,

            "ProcessType": ctx.process_type,
            "SubType": ctx.subtype,

            "Source": {
                "Bucket": ctx.source_bucket,
                "Key": ctx.source_key,
                "VersionId": ctx.source_version_id,
                "Metadata": source_meta,
                "SHA256": source_sha256
            },

            "AuthorityRule": asdict(authority_rule),

            "Policy": policy,

            "Signature": {
                "Format": ctx.signature_format,
                "Policy": ctx.signature_policy,

                "SignerID": ctx.signer_id,
                "SignerName": ctx.signer_name,
                "SignerRoles": ctx.signer_roles,

                "CertificateRef": ctx.signer_certificate_ref,
                "CertificateInfo": sign_result.get(
                    "certificate_info",
                    certificate_info
                ),

                "Provider": sign_result.get("provider"),
                "ProviderTransactionID": sign_result.get(
                    "provider_transaction_id"
                ),

                "TimestampToken": sign_result.get(
                    "timestamp_token"
                ),

                "Conformance": sign_result.get(
                    "conformance"
                )
            },

            "HITL": {
                "Authorized": ctx.hitl_authorized,
                "HumanDecisionID": ctx.human_decision_id,
                "Approvals": ctx.approvals
            },

            "SignedDocument": signed_artifact,
            "SignatureArtifact": signature_artifact,
            "SignedSHA256": signed_sha256,

            "Verification": verification,

            "TransferMode": (
                "INLINE"
                if document_bytes is not None
                else "PRESIGNED_S3"
            ),

            "CorrelationID": ctx.correlation_id,
            "WorkflowARN": ctx.workflow_arn,
            "AgentTrace": ctx.agent_trace,
            "EventVersion": ctx.event_version,

            "Timestamp": now_iso(),
            "Simulation": SIMULATE
        }

        evidence_artifact = store_artifact(
            f"{base_prefix}/evidence.json",
            json.dumps(
                evidence,
                ensure_ascii=False,
                default=str,
                indent=2
            ).encode("utf-8"),
            "application/json"
        )

        result = {
            "status": "ok",

            "OperationID": operation_id,

            "TenantID": ctx.tenant_id,
            "CaseID": ctx.case_id,
            "DocumentID": ctx.document_id,

            "ProcessType": ctx.process_type,
            "SubType": ctx.subtype,

            "SourceSHA256": source_sha256,
            "SignedSHA256": signed_sha256,

            "SignatureFormat": ctx.signature_format,
            "SignaturePolicy": policy,

            "SignerID": ctx.signer_id,

            "SignedDocument": signed_artifact,
            "SignatureArtifact": signature_artifact,
            "EvidenceArtifact": evidence_artifact,

            "ProviderTransactionID": sign_result.get(
                "provider_transaction_id"
            ),

            "Verification": verification,

            "AuthorityRule": asdict(authority_rule),

            "HITLAuthorized": ctx.hitl_authorized,
            "HumanDecisionID": ctx.human_decision_id,

            "TransferMode": evidence["TransferMode"],

            "CorrelationID": ctx.correlation_id,

            "Timestamp": now_iso(),

            "Simulation": SIMULATE
        }

        # -----------------------------------------------------------
        # 12. Estado.
        # -----------------------------------------------------------

        update_operation(
            ctx,
            idempotency_key,
            "SIGNED",
            {
                "SignedDocument": signed_artifact or {},
                "SignatureArtifact": signature_artifact or {},
                "EvidenceArtifact": evidence_artifact,
                "SignedSHA256": signed_sha256 or "",
                "Verification": verification,
                "ProviderTransactionID": (
                    sign_result.get("provider_transaction_id")
                    or ""
                ),
                "SignaturePolicy": policy,
                "CompletedAt": now_iso()
            }
        )

        # -----------------------------------------------------------
        # 13. Auditoria / evento.
        # -----------------------------------------------------------

        audit_log(
            ctx,
            operation_id,
            "DOCUMENT_SIGNED",
            "OK",
            result
        )

        publish_event(
            "IABS.DocumentSigned",
            ctx,
            result
        )

        # -----------------------------------------------------------
        # 14. Exporter judicial/previdenciário.
        # -----------------------------------------------------------

        try:
            exporter_response = notify_judicial_exporter(
                ctx,
                result
            )
        except Exception as exc:
            logger.exception(
                "Falha ao notificar Judicial Exporter."
            )
            exporter_response = {
                "status": "error",
                "error": str(exc)
            }

        result["ExporterNotification"] = exporter_response

        return result

    except Exception as exc:
        logger.exception(
            "Falha na assinatura ICP-Brasil."
        )

        try:
            update_operation(
                ctx,
                idempotency_key,
                "ERROR",
                {
                    "ErrorType": type(exc).__name__,
                    "ErrorMessage": str(exc)[:1000],
                    "FailedAt": now_iso()
                }
            )
        except Exception:
            logger.exception(
                "Falha ao atualizar status ERROR."
            )

        audit_log(
            ctx,
            operation_id,
            "DOCUMENT_SIGN_FAILED",
            "ERROR",
            {
                "ErrorType": type(exc).__name__,
                "ErrorMessage": str(exc)
            }
        )

        publish_event(
            "IABS.DocumentSigningFailed",
            ctx,
            {
                "OperationID": operation_id,
                "ErrorType": type(exc).__name__,
                "ErrorMessage": str(exc)
            }
        )

        raise


# ===========================================================================
# BATCH SIGNING
# ===========================================================================

def build_document_event(
    parent_event: Dict[str, Any],
    document: Dict[str, Any]
) -> Dict[str, Any]:
    """
    Mescla cabeçalho do batch com campos específicos de cada documento.
    """

    base = {
        key: value
        for key, value in parent_event.items()
        if key not in ("Documents", "documents")
    }

    base.update(document)

    return base


def sign_batch(
    event: Dict[str, Any]
) -> Dict[str, Any]:
    documents = event.get("Documents") or event.get("documents") or []

    if not isinstance(documents, list) or not documents:
        raise ValueError(
            "Documents deve ser uma lista não vazia."
        )

    results = []

    success = 0
    hitl_required = 0
    errors = 0
    in_progress = 0

    for index, document in enumerate(documents, start=1):
        try:
            child_event = build_document_event(
                event,
                document
            )

            result = sign_one_document(
                child_event
            )

            result["BatchIndex"] = index
            results.append(result)

            status = result.get("status")

            if status == "ok":
                success += 1

            elif status == "hitl_required":
                hitl_required += 1

            elif status == "in_progress":
                in_progress += 1

            else:
                errors += 1

        except Exception as exc:
            errors += 1

            results.append(
                {
                    "BatchIndex": index,
                    "DocumentID": document.get("DocumentID"),
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "error": str(exc),
                    "Timestamp": now_iso()
                }
            )

    total = len(documents)

    if success == total:
        overall_status = "ok"

    elif success > 0 or hitl_required > 0 or in_progress > 0:
        overall_status = "partial"

    else:
        overall_status = "error"

    return {
        "status": overall_status,

        "BatchID": event.get("BatchID") or new_id("BATCH"),

        "TenantID": event.get("TenantID"),
        "CaseID": event.get("CaseID"),
        "ProcessType": event.get("ProcessType"),

        "TotalDocuments": total,
        "Success": success,
        "HITLRequired": hitl_required,
        "InProgress": in_progress,
        "Errors": errors,

        "Results": results,

        "Timestamp": now_iso()
    }


# ===========================================================================
# LAMBDA HANDLER
# ===========================================================================

def lambda_handler(
    event: Dict[str, Any],
    context: Optional[Any] = None
) -> Dict[str, Any]:
    """
    Modos suportados:

    1. Assinatura única:
        TenantID, CaseID, DocumentID, SourceS3URI...

    2. Batch:
        TenantID, CaseID, ProcessType, Documents:[...]

    3. Event wrapper:
        {"payload": {...}}
    """

    payload = event.get("payload") or event

    try:
        if payload.get("Documents") or payload.get("documents"):
            return sign_batch(payload)

        return sign_one_document(payload)

    except ValueError as exc:
        return {
            "status": "invalid_input",
            "error": str(exc),
            "Timestamp": now_iso()
        }

    except Exception as exc:
        return {
            "status": "error",
            "error_type": type(exc).__name__,
            "error": str(exc),
            "Timestamp": now_iso()
        }


# ===========================================================================
# EXEMPLOS
# ===========================================================================

if __name__ == "__main__":
    example = {
        "TenantID": "TJ-SP",
        "CaseID": "JUD-2026-0001",
        "ProcessType": "Judicial",

        "SignerID": "MAGISTRADO-001",
        "SignerName": "Magistrado Exemplo",
        "SignerRoles": ["MAGISTRADO"],

        "HITLAuthorized": True,
        "HumanDecisionID": "HDEC-2026-001",

        "Approvals": [
            {
                "ApproverID": "MAGISTRADO-001",
                "Role": "MAGISTRADO",
                "Approved": True
            }
        ],

        "SignaturePolicy": "AUTO",
        "TimestampRequired": True,

        "CorrelationID": "corr-001",

        "Documents": [
            {
                "DocumentID": "DOC-001",
                "SubType": "Sentenca",
                "SourceS3URI": (
                    "s3://iabs-documents/"
                    "TJ-SP/JUD-2026-0001/sentenca.pdf"
                ),
                "ContentType": "application/pdf",
                "CertificateRef": "cert-ref-001"
            },
            {
                "DocumentID": "DOC-002",
                "SubType": "Anexo",
                "SourceS3URI": (
                    "s3://iabs-documents/"
                    "TJ-SP/JUD-2026-0001/anexo.pdf"
                ),
                "ContentType": "application/pdf",
                "CertificateRef": "cert-ref-001"
            }
        ]
    }

    print(
        json.dumps(
            example,
            ensure_ascii=False,
            indent=2
        )
    )
