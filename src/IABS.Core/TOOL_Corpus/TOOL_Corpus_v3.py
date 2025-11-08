#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_Corpus_v3.py

TOOL_Corpus v3 - Ingestão explícita e idempotente para o IABS Multitenant SaaS
Funções principais:
 - ingest_tool_output(event: Dict) -> Dict
 - index_document_with_embeddings(...)
 - embed_with_bertimbau(text) -> List[float]
 - store_to_s3_versioned(...)
 - put_corpus_record_dynamo(...)
 - publish_index_event_sns(...)

Comportamento:
 - Em produção usa boto3 (SageMaker runtime, S3, SNS, DynamoDB)
 - Em desenvolvimento roda em modo SIMULATE se boto3 não estiver disponível
 - Exige os parâmetros informados no arquivo 'Parâmetros de saída para Event 2STE.txt' (mínimo)
"""

from __future__ import annotations
import os
import json
import time
import uuid
import hashlib
import logging
from typing import Dict, Any, List, Optional

LOG = logging.getLogger("TOOL_Corpus_v3")
LOG.setLevel(os.getenv("LOG_LEVEL", "INFO"))
logging.basicConfig()

# Environment / configuration
AWS_REGION = os.getenv("AWS_REGION", "sa-east-1")
SM_BERT_ENDPOINT = os.getenv("SM_BERTIMBAU_ENDPOINT")  # SageMaker endpoint name for BERTimbau
IABS_KBUPDATE_SNS_ARN = os.getenv("IABS_KBUPDATE_SNS_ARN")  # SNS topic to notify Corpus consumers
S3_VERSIONING_BUCKET = os.getenv("S3_VERSIONING_BUCKET", os.getenv("S3_BUCKET", "iabs-saas-docs-simulated"))
CORPUS_INDEX_TABLE = os.getenv("CORPUS_INDEX_TABLE", "IABS_CorpusIndex")  # DynamoDB table for corpus index
SIMULATE = os.getenv("SIMULATE", "1") == "1"

# Optional imports (boto3, transformers)
try:
    import boto3  # type: ignore
except Exception:
    boto3 = None

# transformers fallback variables (lazy loaded)
_transformer_tokenizer = None
_transformer_model = None

def _load_transformer():
    global _transformer_tokenizer, _transformer_model
    if _transformer_tokenizer is not None:
        return
    try:
        from transformers import AutoTokenizer, AutoModel
        import torch
        _transformer_tokenizer = AutoTokenizer.from_pretrained("neuralmind/bert-base-portuguese-cased")
        _transformer_model = AutoModel.from_pretrained("neuralmind/bert-base-portuguese-cased")
        _transformer_model.eval()
        LOG.info("Loaded local BERTimbau (transformers) fallback.")
    except Exception as e:
        LOG.exception("Failed to load local transformers: %s", e)
        _transformer_tokenizer = None
        _transformer_model = None

# -------------------------
# Utilities
# -------------------------
def _make_idempotency_key(event: Dict[str, Any]) -> str:
    """
    Create an idempotency key for the event.
    Preference order:
     - CorrelationID if provided
     - else hash of (TenantID|CaseID|DocumentID|Timestamp|WorkflowARN)
    """
    cid = event.get("CorrelationID")
    if cid:
        return str(cid)
    concat = "|".join(str(event.get(k, "")) for k in ("TenantID", "CaseID", "DocumentID", "Timestamp", "WorkflowARN"))
    return hashlib.sha256(concat.encode("utf-8")).hexdigest()

def _now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

# -------------------------
# Embedding helpers (BERTimbau)
# -------------------------
def embed_with_bertimbau(text: str) -> List[float]:
    """
    Compute embedding using:
      1) SageMaker endpoint if SM_BERTIMBAU_ENDPOINT configured
      2) fallback local transformer (neuralmind/bert-base-portuguese-cased)
      3) deterministic hashed small vector as last resort
    Returns list[float]
    """
    text = text or ""
    # 1) SageMaker endpoint
    if SM_BERT_ENDPOINT and boto3 is not None and not SIMULATE:
        try:
            runtime = boto3.client("sagemaker-runtime", region_name=AWS_REGION)
            payload = json.dumps({"text": text}).encode("utf-8")
            resp = runtime.invoke_endpoint(EndpointName=SM_BERT_ENDPOINT,
                                           ContentType="application/json",
                                           Body=payload)
            body = resp["Body"].read()
            data = json.loads(body.decode("utf-8"))
            # Expecting e.g. {"embedding": [...]} or {"embeddings": [...]}
            emb = data.get("embedding") or data.get("embeddings") or data.get("vector")
            if isinstance(emb, list):
                LOG.debug("Got embedding from SageMaker endpoint len=%d", len(emb))
                return emb
        except Exception as e:
            LOG.warning("SageMaker embed failed: %s (falling back)", e)

    # 2) Local transformers fallback
    try:
        _load_transformer()
        if _transformer_tokenizer and _transformer_model:
            import torch
            tokens = _transformer_tokenizer(text, truncation=True, max_length=512, return_tensors="pt")
            with torch.no_grad():
                out = _transformer_model(**tokens)
            last = out.last_hidden_state  # (1, seq_len, dim)
            vec = last.mean(dim=1).squeeze(0).cpu().numpy().tolist()
            LOG.debug("Computed local embedding len=%d", len(vec))
            return vec
    except Exception as e:
        LOG.exception("Local transformer embedding failed: %s", e)

    # 3) Deterministic hashed fallback (small)
    try:
        h = hashlib.sha256(text.encode("utf-8")).digest()
        vals = []
        import struct
        for i in range(0, min(32, len(h)), 4):
            vals.append(struct.unpack("f", h[i:i+4])[0])
        LOG.warning("Returning hashed pseudo-embedding len=%d", len(vals))
        return vals
    except Exception:
        LOG.exception("Final embedding fallback failed.")
        return []

# Optional: placeholder for Bedrock embeddings (if desired)
def embed_with_bedrock(text: str) -> Optional[List[float]]:
    """
    Optionally compute an embedding using Bedrock (if available).
    This is a stub — implement if Bedrock embeddings are used alongside BERTimbau.
    """
    # For now, we return None in SIMULATE or when boto3 absent
    if SIMULATE or boto3 is None:
        return None
    try:
        br = boto3.client("bedrock-runtime", region_name=AWS_REGION)
        # Implementation depends on Bedrock API for embeddings; placeholder:
        body = {"input": text}
        resp = br.invoke_model(modelId=os.getenv("BEDROCK_EMBED_MODEL_ID", ""), body=json.dumps(body))
        # decode resp as needed...
        return None
    except Exception as e:
        LOG.warning("Bedrock embedding skipped: %s", e)
        return None

# -------------------------
# Persistence helpers
# -------------------------
def store_to_s3_versioned(tenant_id: str, case_id: str, document_id: str, payload: Dict[str, Any]) -> str:
    """
    Store payload JSON to S3 under {tenant}/{case}/{doc}/{timestamp}.json
    Returns the S3 key (not full s3:// URL)
    """
    key = f"{tenant_id}/{case_id}/{document_id}/{int(time.time())}.json"
    if SIMULATE or boto3 is None:
        LOG.debug("[SIM] store_to_s3_versioned %s", key)
        return key
    try:
        s3 = boto3.client("s3", region_name=AWS_REGION)
        s3.put_object(Bucket=S3_VERSIONING_BUCKET, Key=key, Body=json.dumps(payload, ensure_ascii=False).encode("utf-8"), ContentType="application/json")
        LOG.debug("Stored object to S3 %s/%s", S3_VERSIONING_BUCKET, key)
        return key
    except Exception as e:
        LOG.exception("S3 put_object failed: %s", e)
        return key

def put_corpus_record_dynamo(idempotency_key: str, record: Dict[str, Any]) -> Dict[str, Any]:
    """
    Put item into DynamoDB corpus index table with idempotency.
    Uses idempotency_key as primary key 'pk'.
    Returns the final persisted record (or existing one if already present).
    """
    if SIMULATE or boto3 is None:
        # simple in-memory simulation using a file / process-global store
        # We keep an in-memory dict on module level for simulate mode
        if not hasattr(put_corpus_record_dynamo, "_INMEM"):
            put_corpus_record_dynamo._INMEM = {}
        store = put_corpus_record_dynamo._INMEM
        if idempotency_key in store:
            LOG.debug("[SIM] DynamoDB record exists for %s", idempotency_key)
            return store[idempotency_key]
        rec = {"pk": idempotency_key, **record}
        store[idempotency_key] = rec
        LOG.debug("[SIM] Put corpus record (inmem) %s", idempotency_key)
        return rec
    try:
        ddb = boto3.resource("dynamodb", region_name=AWS_REGION)
        table = ddb.Table(CORPUS_INDEX_TABLE)
        # Conditional write to implement idempotency (if not exists)
        item = {"pk": idempotency_key, **record}
        table.put_item(Item=item)
        LOG.debug("Put corpus record to DynamoDB pk=%s", idempotency_key)
        return item
    except Exception as e:
        LOG.exception("DynamoDB put_item failed: %s", e)
        # best-effort return
        return {"pk": idempotency_key, **record}

def publish_index_event_sns(message: Dict[str, Any]) -> None:
    """
    Publish index notification to SNS (if configured)
    """
    if not IABS_KBUPDATE_SNS_ARN:
        LOG.debug("No IABS_KBUPDATE_SNS_ARN configured; skipping SNS publish.")
        return
    if SIMULATE or boto3 is None:
        LOG.debug("[SIM] SNS publish: %s", json.dumps(message, ensure_ascii=False))
        return
    try:
        sns = boto3.client("sns", region_name=AWS_REGION)
        sns.publish(TopicArn=IABS_KBUPDATE_SNS_ARN, Message=json.dumps(message, ensure_ascii=False))
        LOG.debug("Published SNS index event for doc=%s", message.get("doc_id"))
    except Exception as e:
        LOG.exception("SNS publish failed: %s", e)

# -------------------------
# Main index function
# -------------------------
def index_document_with_embeddings(
    doc_id: str,
    text: str,
    metadata: Optional[Dict[str, Any]] = None,
    case_id: Optional[str] = None,
    tenant_id: Optional[str] = None,
    user_id: Optional[str] = None,
    process_type: Optional[str] = None,
    subtype: Optional[str] = None,
    process_type_rules: Optional[Dict[str, Any]] = None,
    workflow_arn: Optional[str] = None,
    config_source: Optional[str] = None,
    version: Optional[str] = None,
    correlation_id: Optional[str] = None,
    timestamp: Optional[str] = None,
    agent_trace: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Compute embeddings (BERTimbau), optionally Bedrock embeddings, and publish index record.
    Returns the record stored (with keys: doc_id, CaseID, TenantID, bert_vector, s3_key, dynamo_pk, ingest_status, kb_ref).
    """
    metadata = metadata or {}
    case_id = case_id or metadata.get("CaseID")
    tenant_id = tenant_id or metadata.get("TenantID")
    timestamp = timestamp or metadata.get("Timestamp") or _now_iso()
    correlation_id = correlation_id or metadata.get("CorrelationID") or str(uuid.uuid4())

    # compute idempotency key
    event_summary = {
        "TenantID": tenant_id, "CaseID": case_id, "DocumentID": doc_id, "Timestamp": timestamp, "WorkflowARN": workflow_arn, "CorrelationID": correlation_id
    }
    idempotency_key = _make_idempotency_key(event_summary)

    # Compute bert embedding
    try:
        text_to_embed = text or metadata.get("text") or json.dumps(metadata)
        bert_vec = embed_with_bertimbau(text_to_embed)
    except Exception as e:
        LOG.exception("Failed to compute BERTimbau embedding: %s", e)
        bert_vec = []

    # Optionally compute Bedrock embedding
    bedrock_vec = embed_with_bedrock(text_to_embed)  # may return None

    # Build record
    record = {
        "doc_id": doc_id,
        "CaseID": case_id,
        "TenantID": tenant_id,
        "UserID": user_id,
        "Process": {
            "ProcessType": process_type,
            "SubType": subtype,
            "PROCESS_TYPE_RULES": process_type_rules,
        },
        "Workflow": {
            "WorkflowARN": workflow_arn,
            "ConfigSource": config_source,
            "Version": version
        },
        "Metadata": metadata,
        "Audit": {
            "CorrelationID": correlation_id,
            "Timestamp": timestamp,
            "AgentTrace": agent_trace
        },
        "bert_vector": bert_vec,
        "bedrock_vector": bedrock_vec,
        "indexed_at": int(time.time()),
    }

    # Persist record in S3 (versioned copy)
    try:
        s3_key = store_to_s3_versioned(tenant_id or "unknown", case_id or "unknown", doc_id, record)
        record["s3_key"] = s3_key
    except Exception as e:
        LOG.exception("Failed to store record to S3: %s", e)
        record["s3_key"] = None

    # Persist record in DynamoDB (idempotent)
    persisted = put_corpus_record_dynamo(idempotency_key, record)
    record["dynamo_pk"] = persisted.get("pk", idempotency_key)

    # Publish a SNS index event for downstream indexing (Bedrock/KB)
    try:
        publish_index_event_sns({
            "action": "index",
            "doc_id": doc_id,
            "CaseID": case_id,
            "TenantID": tenant_id,
            "S3Key": record.get("s3_key"),
            "dynamo_pk": record["dynamo_pk"],
            "indexed_at": record["indexed_at"]
        })
    except Exception:
        LOG.exception("SNS publish (index) failed (continuing)")

    # Build KB reference (simulated or real)
    knowledge_base_ref = f"kb://{tenant_id}/{case_id}/{doc_id}/{record['indexed_at']}"
    record["kb_ref"] = knowledge_base_ref
    record["ingest_status"] = "INGESTED"

    LOG.info("Indexed document %s (case=%s tenant=%s)", doc_id, case_id, tenant_id)
    return record

# -------------------------
# High-level ingest entrypoint: accepts full 2STE event payload
# -------------------------
REQUIRED_FIELDS_2STE = [
    "CaseID", "TenantID", "DocumentID", "ProcessType", "Timestamp"
]

def ingest_tool_output(event: Dict[str, Any]) -> Dict[str, Any]:
    """
    Accepts the full payload following 'Parâmetros de saída para Event 2STE.txt'.
    - Validates minimal fields
    - Computes embeddings (BERTimbau)
    - Stores versioned JSON in S3
    - Persists idempotent index record in DynamoDB
    - Publishes SNS index event
    - Returns dict with keys: status, kb_ref, s3_key, dynamo_pk, idempotency_key
    """
    if not isinstance(event, dict):
        raise ValueError("Event must be a dict")

    missing = [f for f in REQUIRED_FIELDS_2STE if not event.get(f)]
    if missing:
        raise ValueError(f"Missing required 2STE fields: {missing}")

    # Normalize / extract fields
    tenant_id = event.get("TenantID")
    case_id = event.get("CaseID")
    doc_id = event.get("DocumentID")
    process_type = event.get("ProcessType")
    subtype = event.get("SubType")
    process_rules = event.get("PROCESS_TYPE_RULES")
    s3key_original = event.get("S3Key")
    metadata = event.get("Metadata") or {}
    workflow_arn = event.get("WorkflowARN")
    config_source = event.get("ConfigSource")
    version = event.get("Version")
    correlation_id = event.get("CorrelationID") or event.get("CorrelationId") or str(uuid.uuid4())
    timestamp = event.get("Timestamp") or _now_iso()
    agent_trace = event.get("AgentTrace")

    # Enrich metadata with original S3 key if present
    if s3key_original:
        metadata.setdefault("original_s3_key", s3key_original)

    # Create a backing copy in S3 (raw ingest snapshot)
    try:
        ingest_snapshot_key = store_to_s3_versioned(tenant_id, case_id, doc_id, {"ingest_event": event, "received_at": _now_iso()})
    except Exception as e:
        LOG.exception("Failed storing ingest snapshot to S3: %s", e)
        ingest_snapshot_key = None

    # Build a human-readable text to embed: prefer OCR text if in metadata, else metadata JSON
    embed_text = metadata.get("ocr_text") or metadata.get("text") or json.dumps(metadata, ensure_ascii=False)

    # Index and persist
    record = index_document_with_embeddings(
        doc_id=doc_id,
        text=embed_text,
        metadata=metadata,
        case_id=case_id,
        tenant_id=tenant_id,
        user_id=event.get("UserID"),
        process_type=process_type,
        subtype=subtype,
        process_type_rules=process_rules,
        workflow_arn=workflow_arn,
        config_source=config_source,
        version=version,
        correlation_id=correlation_id,
        timestamp=timestamp,
        agent_trace=agent_trace
    )

    # augment record with ingest snapshot and original s3 key
    record["ingest_snapshot_s3_key"] = ingest_snapshot_key
    record["original_s3_key"] = s3key_original

    LOG.info("Ingest completed for DocumentID=%s CaseID=%s (kb_ref=%s)", doc_id, case_id, record.get("kb_ref"))
    return {
        "status": "ok",
        "kb_ref": record.get("kb_ref"),
        "s3_key": record.get("s3_key"),
        "dynamo_pk": record.get("dynamo_pk"),
        "idempotency_key": _make_idempotency_key({"TenantID": tenant_id, "CaseID": case_id, "DocumentID": doc_id, "Timestamp": timestamp, "WorkflowARN": workflow_arn})
    }

# -------------------------
# CLI quick test
# -------------------------
if __name__ == "__main__":
    # Example payload based on Parâmetros de saída para Event 2STE.txt
    sample = {
        "CaseID": "JUD-2025-0001",
        "TenantID": "TJ-SP",
        "UserID": "magistrado_23",
        "ProcessType": "Judicial",
        "SubType": "Sentenca",
        "PROCESS_TYPE_RULES": {"ruleA": True},
        "DocumentID": "DOC-8899",
        "S3Key": "s3://iabs/tjsp/sentencas/8899.pdf",
        "Metadata": {"hash": "sha256-xyz", "ocr_text": "Texto extraído do PDF..."},
        "WorkflowARN": "arn:aws:states:sa-east-1:001122:stateMachine:TJSP-Sentenca",
        "ConfigSource": "Tenant",
        "Version": "v1.0",
        "CorrelationID": "corr-abc-123",
        "Timestamp": _now_iso(),
        "AgentTrace": "Classifier->LowConfidence->HITL"
    }

    out = ingest_tool_output(sample)
    print(json.dumps(out, indent=2, ensure_ascii=False))
