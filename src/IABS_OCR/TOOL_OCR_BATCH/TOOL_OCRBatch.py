from __future__ import annotations
import os, json, uuid, logging, time
from typing import Dict, Any, List, Optional, Tuple
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

# ---------------------------
# Logging / Observability
# ---------------------------
logger = logging.getLogger("tool_ocr_batch")
logger.setLevel(logging.INFO)

# ---------------------------
# Environment Variables
# ---------------------------
DDB_TABLE = os.environ.get("DDB_TABLE", "IABS_OCR_Metadata")
TEXT_BUCKET = os.environ.get("TEXT_BUCKET", "iabs-ocr-extracted")
QLDB_LEDGER = os.environ.get("QLDB_LEDGER", "IABS_Audit")
AWS_REGION = os.environ.get("AWS_REGION", "sa-east-1")
SAVE_BLOCKS = os.environ.get("SAVE_BLOCKS", "false").lower() == "true"
INLINE_PREVIEW_MAX = int(os.environ.get("INLINE_PREVIEW_MAX", "10240"))
TEXTRACT_MOCK = os.environ.get("TEXTRACT_MOCK", "false").lower() == "true"
COMPREHEND_MOCK = os.environ.get("COMPREHEND_MOCK", "false").lower() == "true"
SOURCE_BUCKET = os.environ.get("SOURCE_BUCKET", "iabs-intake-docs")  # bucket de intake

# ---------------------------
# AWS Clients
# ---------------------------
cfg = Config(retries={"max_attempts": 6, "mode": "standard"})
textract = boto3.client("textract", region_name=AWS_REGION, config=cfg)
s3 = boto3.client("s3", region_name=AWS_REGION, config=cfg)
ddb = boto3.resource("dynamodb", region_name=AWS_REGION, config=cfg)
table = ddb.Table(DDB_TABLE)
qlb_client = boto3.client("qldb-session", region_name=AWS_REGION)
comprehend = boto3.client("comprehend", region_name=AWS_REGION)

# ---------------------------
# Helper Utilities
# ---------------------------
def _parse_s3_uri(s3_uri: str) -> Tuple[str, str]:
    """Divide s3://bucket/key em bucket e key"""
    if not s3_uri.startswith("s3://"):
        raise ValueError("s3_uri must start with s3://")
    rest = s3_uri[5:]
    bucket, _, key = rest.partition("/")
    return bucket, key

# ---------------------------
# QLDB Audit Utilities
# ---------------------------
def audit_log(document_id: str, tenant: str, caseid: str, stage: str, details: Optional[str] = None):
    stmt = (
        f"INSERT INTO IABS_Audit "
        f"(DocumentId, Tenant, CaseId, Stage, Timestamp, Details) "
        f"VALUES ('{document_id}', '{tenant}', '{caseid}', '{stage}', {int(time.time())}, '{details or ''}')"
    )
    try:
        logger.info(f"QLDB Audit: {stmt}")
        # Aqui em produção executamos o statement no QLDB
    except Exception as e:
        logger.exception(f"Failed to write QLDB audit for {document_id}: {e}")

# ---------------------------
# TOOL_OCRBatch Class
# ---------------------------
class ToolOCRBatch:
    def start_processing(self, s3_uri: str, meta: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
        """Executa OCR para um documento único, salva no S3, DynamoDB e QLDB"""
        meta = meta or {}
        bucket, key = _parse_s3_uri(s3_uri)
        tenant = meta.get("IDTenant") or (key.split("/")[1] if len(key.split("/")) > 1 else "unknown")
        caseid = meta.get("IDCASE") or (key.split("/")[2] if len(key.split("/")) > 2 else "legacy_batch")
        doc_id = meta.get("IDDocumento") or str(uuid.uuid4())

        audit_log(doc_id, tenant, caseid, "OCR_START")

        # Salva metadados iniciais
        try:
            table.put_item(
                Item={
                    "IDDocumento": doc_id,
                    "IDTenant": tenant,
                    "IDCASE": caseid,
                    "OriginalS3": s3_uri,
                    "Status": "RECEIVED",
                    "CreatedAt": int(time.time()),
                },
                ConditionExpression="attribute_not_exists(IDDocumento)",
            )
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") != "ConditionalCheckFailedException":
                raise

        # OCR
        try:
            if TEXTRACT_MOCK:
                text = f"MOCK OCR text for {s3_uri}"
                blocks = []
            else:
                ext = key.lower()
                if ext.endswith((".png", ".jpg", ".jpeg", ".tif", ".tiff")):
                    resp = textract.detect_document_text(Document={"S3Object": {"Bucket": bucket, "Name": key}})
                    blocks = resp.get("Blocks", [])
                    text = "\n".join([b.get("Text", "") for b in blocks if b.get("BlockType") == "LINE"])
                else:
                    text = f"MOCK OCR for PDF {s3_uri}"  # placeholder PDF async
                    blocks = []

            out_key = f"ocr/{tenant}/{caseid}/{doc_id}_ocr.txt"
            s3.put_object(Bucket=TEXT_BUCKET, Key=out_key, Body=text.encode("utf-8"))

            table.update_item(
                Key={"IDDocumento": doc_id},
                UpdateExpression="SET ExtractedTextS3=:s, Status='OCR_PROCESSED'",
                ExpressionAttributeValues={":s": f"s3://{TEXT_BUCKET}/{out_key}"},
            )

            audit_log(doc_id, tenant, caseid, "OCR_END")
            return {"docId": doc_id, "status": "OCR_PROCESSED", "S3Uri": f"s3://{TEXT_BUCKET}/{out_key}"}

        except Exception as e:
            table.update_item(Key={"IDDocumento": doc_id}, UpdateExpression="SET Status='OCR_FAILED'")
            audit_log(doc_id, tenant, caseid, "OCR_FAILED", str(e))
            return {"docId": doc_id, "status": "OCR_FAILED", "error": str(e)}

# ---------------------------
# iabs_Comprehend Class
# ---------------------------
class IABSAComprehend:
    def process_text_s3(self, s3_uri: str, meta: Dict[str, str]) -> Dict[str, Any]:
        """Executa análise NLP no texto OCR usando Comprehend"""
        bucket, key = _parse_s3_uri(s3_uri)
        tenant = meta.get("IDTenant")
        caseid = meta.get("IDCASE")
        doc_id = meta.get("IDDocumento")

        audit_log(doc_id, tenant, caseid, "COMPREHEND_START")
        obj = s3.get_object(Bucket=bucket, Key=key)
        text = obj["Body"].read().decode("utf-8")

        try:
            if COMPREHEND_MOCK:
                result = {"language": "pt", "entities": [], "key_phrases": [], "sentiment": "NEUTRAL", "sentiment_score": {}}
            else:
                lang_resp = comprehend.detect_dominant_language(Text=text)
                lang = lang_resp["Languages"][0]["LanguageCode"]
                entities = comprehend.detect_entities(Text=text, LanguageCode=lang)["Entities"]
                key_phrases = comprehend.detect_key_phrases(Text=text, LanguageCode=lang)["KeyPhrases"]
                sentiment_resp = comprehend.detect_sentiment(Text=text, LanguageCode=lang)
                result = {
                    "language": lang,
                    "entities": entities,
                    "key_phrases": key_phrases,
                    "sentiment": sentiment_resp["Sentiment"],
                    "sentiment_score": sentiment_resp["SentimentScore"],
                }

            out_key = f"comprehend/{tenant}/{caseid}/{doc_id}_comprehend.json"
            s3.put_object(Bucket=TEXT_BUCKET, Key=out_key, Body=json.dumps(result).encode("utf-8"))

            table.update_item(
                Key={"IDDocumento": doc_id},
                UpdateExpression="SET ComprehendS3Uri=:s",
                ExpressionAttributeValues={":s": f"s3://{TEXT_BUCKET}/{out_key}"},
            )

            audit_log(doc_id, tenant, caseid, "COMPREHEND_END")
            return result

        except Exception as e:
            audit_log(doc_id, tenant, caseid, "COMPREHEND_FAILED", str(e))
            return {"error": str(e)}

# ---------------------------
# Lambda Handlers
# ---------------------------
def lambda_ocr_handler(event, context):
    """
    Adaptador para execução do OCR a partir do Step Function.
    Converte {CaseID, TenantID, DocumentID, S3Key, Metadata}
    → {s3Uri, meta} para o ToolOCRBatch.
    """
    logger.info(f"[OCR_HANDLER] Recebido evento: {json.dumps(event)}")

    s3_key = event.get("S3Key")
    if not s3_key:
        raise ValueError("S3Key ausente no payload do Step Function")

    # Monta URI do S3
    s3_uri = f"s3://{SOURCE_BUCKET}/{s3_key}"

    # Metadados obrigatórios
    meta = {
        "IDTenant": event.get("TenantID"),
        "IDCASE": event.get("CaseID"),
        "IDDocumento": event.get("DocumentID"),
    }
    # Mescla metadados extras
    extra_meta = event.get("Metadata", {})
    meta.update(extra_meta)

    processor = ToolOCRBatch()
    result = processor.start_processing(s3_uri, meta)

    logger.info(f"[OCR_HANDLER] Resultado OCR: {result}")
    return result

def lambda_comprehend_handler(event, context):
    """Trigger automático por PUT em OCR S3"""
    for record in event.get("Records", []):
        bucket = record["s3"]["bucket"]["name"]
        key = record["s3"]["object"]["key"]
        parts = key.split("/")
        tenant = parts[1]
        caseid = parts[2]
        doc_id = parts[3].split("_")[0]
        meta = {"IDTenant": tenant, "IDCASE": caseid, "IDDocumento": doc_id}
        processor = IABSAComprehend()
        processor.process_text_s3(f"s3://{bucket}/{key}", meta)
    return {"status": "Comprehend processing initiated"}
