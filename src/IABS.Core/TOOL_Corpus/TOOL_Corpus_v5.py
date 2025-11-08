#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_Corpus_v5.py
Versão 5 - Ingestão e indexação do corpus (IABS Multitenant SaaS)
- Suporta entrada 2STE (ingest_event_2ste)
- Sanitiza metadados
- Embeddings híbridos: SageMaker (BERTimbau) -> fallback Bedrock (Titan/Claude)
- Persistência em S3 + DynamoDB
- Audit trail em DynamoDB (AUDIT_TABLE)
- Modo resiliente: em caso de erro, gera dados simulados e marca simulated=True
- Comentários detalhados em Português (linha-a-linha)
"""

import os
import json
import gzip
import time
import logging
import hashlib
from datetime import datetime, timezone
from typing import Any, Dict, Optional, List

import boto3
from botocore.exceptions import ClientError

# -----------------------------
# CONFIG: VARIÁVEIS DE AMBIENTE
# -----------------------------
# Nome das tabelas e buckets (configurar na AWS Lambda environment variables)
CORPUS_DDB_TABLE = os.getenv("CORPUS_DDB_TABLE", "IABS_Corpus_v4")      # tabela principal do corpus
AUDIT_TABLE = os.getenv("AUDIT_TABLE", "IABS_Corpus_Audit")           # tabela de auditoria
OUTPUT_S3_BUCKET = os.getenv("OUTPUT_S3_BUCKET", "")                  # bucket para armazenar documentos/metadata
CACHE_TTL_SECONDS = int(os.getenv("CACHE_TTL_SECONDS", str(7 * 24 * 3600)))  # TTL padrão em segundos
SAGEMAKER_EMBEDDING_ENDPOINT = os.getenv("SAGEMAKER_EMBEDDING_ENDPOINT", "")  # endpoint BERTimbau (SageMaker)
BEDROCK_MODEL_ID = os.getenv("BEDROCK_MODEL_ID", "")                  # modelo Bedrock (opcional)
GZIP_UPLOAD = os.getenv("GZIP_UPLOAD", "true").lower() == "true"      # comprimir texto ao enviar para S3?
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")

# -----------------------------
# LOGGING
# -----------------------------
logger = logging.getLogger("TOOL_Corpus_v5")
logger.setLevel(LOG_LEVEL)

# -----------------------------
# CLIENTES AWS
# -----------------------------
session = boto3.session.Session()
s3 = boto3.client("s3")
dynamodb = boto3.resource("dynamodb")
dynamodb_client = boto3.client("dynamodb")
sagemaker_runtime = boto3.client("sagemaker-runtime")
# Bedrock: pode não estar disponível em todas as contas/regiões; tentar inicializar
try:
    bedrock = boto3.client("bedrock-runtime")
except Exception:
    bedrock = None

# -----------------------------
# UTILITÁRIOS AUXILIARES
# -----------------------------
def now_iso() -> str:
    """Retorna timestamp ISO em UTC."""
    return datetime.now(timezone.utc).isoformat()

def sha256_hex(s: str) -> str:
    """Hash SHA256 hex para gerar chaves reprodutíveis."""
    return hashlib.sha256(s.encode("utf-8")).hexdigest()

def safe_json(obj: Any) -> Any:
    """Garante que o objeto é serializável para JSON (converte Decimals, etc)."""
    try:
        return json.loads(json.dumps(obj, default=str))
    except Exception:
        return str(obj)

# -----------------------------
# FUNÇÃO: sanitizar / normalizar metadados (2STE -> schema interno)
# -----------------------------
def _sanitize_metadata(event: Dict[str, Any]) -> Dict[str, Any]:
    """
    Normaliza campos do evento 2STE para o schema usado internamente.
    - Garante TenantID, CaseID, ProcessType
    - Consolida S3Bucket/S3Key, DocumentID, CorrelationID, UserID, Version, WorkflowARN
    - Retorna dict 'metadata' pronto para persistência
    """
    # extrai campos principais (aceita variações de nomes)
    tenant = event.get("TenantID") or event.get("tenant_id")
    case_id = event.get("CaseID") or event.get("RecordID") or event.get("case_id")
    process_type = event.get("ProcessType") or event.get("Category") or event.get("process_type")
    sub_type = event.get("SubType") or event.get("subtype") or event.get("DocumentType")
    s3_bucket = event.get("S3Bucket") or event.get("Bucket")
    s3_key = event.get("S3Key") or event.get("Key")
    document_id = event.get("DocumentID") or event.get("document_id") or (s3_key and sha256_hex(s3_key)[:12])
    correlation = event.get("CorrelationID") or event.get("correlation_id")
    user_id = event.get("UserID") or event.get("user") or "system"
    version = event.get("Version") or event.get("version") or "v1"
    workflow = event.get("WorkflowARN") or event.get("workflow_arn")
    metadata_extra = event.get("Metadata") or event.get("metadata") or {}

    # validação mínima — lançar exceção se campos obrigatórios ausentes
    if not tenant or not case_id or not process_type:
        raise ValueError("Campos obrigatórios ausentes: TenantID, CaseID ou ProcessType")

    # montar dicionário padronizado
    metadata = {
        "TenantID": tenant,
        "CaseID": case_id,
        "ProcessType": process_type,
        "SubType": sub_type,
        "DocumentID": document_id,
        "S3Bucket": s3_bucket,
        "S3Key": s3_key,
        "CorrelationID": correlation,
        "UserID": user_id,
        "Version": version,
        "WorkflowARN": workflow,
        "ReceivedAt": now_iso(),
        "Extra": metadata_extra
    }
    return metadata

# -----------------------------
# FUNÇÃO: audit trail (persistência em AUDIT_TABLE)
# -----------------------------
def _log_audittrail(action: str, tenant: str, case_id: str, doc_id: str, status: str, details: Dict[str, Any]) -> None:
    """
    Grava registro de auditoria na tabela AUDIT_TABLE.
    - action: nome da ação (ingest, embed, store)
    - status: ok / error / fallback
    - details: informações adicionais
    """
    if not AUDIT_TABLE:
        logger.debug("AUDIT_TABLE não configurada; pulando audit log")
        return
    item = {
        "PK": f"AUDIT#{tenant}#{case_id}",
        "SortKey": f"{action}#{int(time.time())}",
        "TenantID": tenant,
        "CaseID": case_id,
        "DocumentID": doc_id,
        "Action": action,
        "Status": status,
        "Timestamp": now_iso(),
        "Details": safe_json(details)
    }
    try:
        tbl = dynamodb.Table(AUDIT_TABLE)
        tbl.put_item(Item=item)
        logger.debug("Audit logged: %s %s", action, doc_id)
    except ClientError:
        logger.exception("Falha ao gravar audit trail")

# -----------------------------
# FUNÇÃO: upload JSON/text para S3 (opcional compressão gzip)
# -----------------------------
def _store_json_s3(bucket: str, key: str, content: Any, compress: bool = GZIP_UPLOAD) -> bool:
    """
    Persiste um objeto JSON/texto em S3.
    - bucket: nome do bucket
    - key: chave S3 (path)
    - content: objeto serializável
    - compress: se True, grava gzip
    Retorna True se sucesso, False caso contrário.
    """
    if not bucket:
        logger.warning("OUTPUT_S3_BUCKET não configurado; pulando upload S3")
        return False
    try:
        body_bytes = json.dumps(content, ensure_ascii=False).encode("utf-8")
        if compress:
            out = gzip.compress(body_bytes)
            s3.put_object(Bucket=bucket, Key=key, Body=out, ContentEncoding="gzip", ContentType="application/json")
        else:
            s3.put_object(Bucket=bucket, Key=key, Body=body_bytes, ContentType="application/json")
        logger.debug("Objeto salvo em S3 s3://%s/%s", bucket, key)
        return True
    except ClientError:
        logger.exception("Erro ao salvar em S3")
    except Exception:
        logger.exception("Erro inesperado no upload S3")
    return False

# -----------------------------
# FUNÇÃO: escrever registro final no DynamoDB (CORPUS)
# -----------------------------
def _write_ddb(table_name: str, item: Dict[str, Any]) -> bool:
    """
    Persiste o registro no DynamoDB (tabela do corpus).
    Retorna True se sucesso, False caso contrário.
    """
    if not table_name:
        logger.warning("CORPUS_DDB_TABLE não configurada; pulando escrita DDB")
        return False
    try:
        tbl = dynamodb.Table(table_name)
        tbl.put_item(Item=safe_json(item))
        logger.debug("Registro salvo em DynamoDB (CaseID=%s DocumentID=%s)", item.get("CaseID"), item.get("DocumentID"))
        return True
    except ClientError:
        logger.exception("Erro ao escrever no DynamoDB")
    except Exception:
        logger.exception("Erro inesperado ao gravar DDB")
    return False

# -----------------------------
# FUNÇÃO: gerar embedding via SageMaker (BERTimbau)
# -----------------------------
def _embed_with_sagemaker(text: str, endpoint: str) -> Optional[List[float]]:
    """
    Invoca endpoint SageMaker para gerar embedding (BERTimbau).
    Espera retorno JSON com chave 'embedding' ou 'predictions'.
    Retorna lista de floats ou None.
    """
    if not endpoint:
        logger.debug("SageMaker embedding endpoint não configurado")
        return None
    try:
        payload = json.dumps({"text": text})
        resp = sagemaker_runtime.invoke_endpoint(EndpointName=endpoint, ContentType="application/json", Body=payload)
        body = resp["Body"].read().decode("utf-8")
        data = json.loads(body)
        # procura por campos comuns
        for key in ("embedding", "embeddings", "predictions", "outputs"):
            if key in data:
                emb = data[key]
                # normalizar se nested
                if isinstance(emb, list) and len(emb) > 0:
                    if isinstance(emb[0], list):
                        return [float(x) for x in emb[0]]
                    elif isinstance(emb[0], (float, int)):
                        return [float(x) for x in emb]
        logger.warning("Resposta SageMaker sem embedding claro: %s", data.keys())
    except ClientError:
        logger.exception("Erro ao chamar SageMaker endpoint")
    except Exception:
        logger.exception("Erro processando resposta SageMaker")
    return None

# -----------------------------
# FUNÇÃO: gerar embedding via Bedrock (fallback)
# -----------------------------
def _embed_with_bedrock(text: str, model_id: str = BEDROCK_MODEL_ID) -> Optional[List[float]]:
    """
    Chama Bedrock (se disponível) para gerar embedding.
    Retorna lista de floats ou None.
    """
    if not bedrock or not model_id:
        logger.debug("Bedrock não configurado ou indisponível")
        return None
    try:
        payload = {"inputText": text}
        resp = bedrock.invoke_model(modelId=model_id, contentType="application/json", accept="application/json", body=json.dumps(payload))
        body = resp.get("body")
        body_bytes = body.read() if hasattr(body, "read") else body
        data = json.loads(body_bytes)
        # extrair embedding em campos típicos
        for key in ("embedding", "embeddings", "output", "outputs"):
            if key in data:
                emb = data[key]
                if isinstance(emb, list) and len(emb) > 0:
                    if isinstance(emb[0], list):
                        return [float(x) for x in emb[0]]
                    elif isinstance(emb[0], (float, int)):
                        return [float(x) for x in emb]
        logger.warning("Resposta Bedrock sem embedding claro")
    except ClientError:
        logger.exception("Erro ao invocar Bedrock")
    except Exception:
        logger.exception("Erro processando resposta Bedrock")
    return None

# -----------------------------
# FUNÇÃO PRINCIPAL: ingest_document (fluxo core)
# -----------------------------
def ingest_document(metadata: Dict[str, Any], text: str, fail_safe: bool = True) -> Dict[str, Any]:
    """
    Fluxo principal de ingestão:
     - Recebe metadata (já sanitizada) e texto (OCR ou extraído)
     - Gera embedding (SageMaker -> Bedrock)
     - Persiste JSON/text no S3 e registro no DynamoDB
     - Registra audit trail
     - Em caso de erro crítico, se fail_safe=True gera dados simulados (simulated=True) e continua
    Retorna um dict com status e dados persistidos.
    """
    tenant = metadata["TenantID"]
    case_id = metadata["CaseID"]
    document_id = metadata["DocumentID"]
    record = {
        "TenantID": tenant,
        "CaseID": case_id,
        "DocumentID": document_id,
        "ProcessType": metadata.get("ProcessType"),
        "SubType": metadata.get("SubType"),
        "ReceivedAt": metadata.get("ReceivedAt"),
        "UserID": metadata.get("UserID"),
        "Version": metadata.get("Version"),
        "WorkflowARN": metadata.get("WorkflowARN"),
        "CorrelationID": metadata.get("CorrelationID"),
        "Simulated": False,
        "Timestamp": now_iso()
    }

    # 1) Tentar gerar embedding via SageMaker BERTimbau
    embedding = None
    try:
        logger.info("Gerando embedding via SageMaker para DocumentID=%s", document_id)
        embedding = _embed_with_sagemaker(text, SAGEMAKER_EMBEDDING_ENDPOINT)
        if embedding:
            logger.debug("Embedding (SageMaker) gerado len=%d", len(embedding))
            _log_audittrail("embed", tenant, case_id, document_id, "ok", {"provider": "sagemaker"})
    except Exception as e:
        logger.exception("Erro no embedding SageMaker: %s", e)
        _log_audittrail("embed", tenant, case_id, document_id, "error", {"provider": "sagemaker", "error": str(e)})

    # 2) Fallback para Bedrock se necessário
    if not embedding:
        try:
            logger.info("Tentando fallback Bedrock para DocumentID=%s", document_id)
            embedding = _embed_with_bedrock(text)
            if embedding:
                logger.debug("Embedding (Bedrock) gerado len=%d", len(embedding))
                _log_audittrail("embed", tenant, case_id, document_id, "ok", {"provider": "bedrock"})
        except Exception as e:
            logger.exception("Erro no embedding Bedrock: %s", e)
            _log_audittrail("embed", tenant, case_id, document_id, "error", {"provider": "bedrock", "error": str(e)})

    # 3) Se ainda sem embedding e fail_safe=True -> criar embedding simulado leve
    if not embedding:
        msg = "Embedding não gerado por nenhum provedor"
        logger.warning(msg)
        if fail_safe:
            # geração de embedding simulado pequeno (determinístico via hash)
            pseudo = sha256_hex(text[:1024])  # usar prefixo para velocidade
            # converter hex para vetor de floats (tamanho reduzido)
            vec = [float(int(pseudo[i:i+4], 16) % 1000) / 1000.0 for i in range(0, min(len(pseudo), 128), 4)]
            embedding = vec
            record["Simulated"] = True
            _log_audittrail("embed", tenant, case_id, document_id, "fallback_simulated", {"note": "simulated_embedding"})
        else:
            _log_audittrail("embed", tenant, case_id, document_id, "error", {"note": msg})
            return {"status": "error", "message": msg}

    # 4) Salvar documento + metadata em S3 (chave por tenant/case/document)
    s3_key_meta = f"corpus/{tenant}/{case_id}/{document_id}.metadata.json"
    s3_key_text = f"corpus/{tenant}/{case_id}/{document_id}.text.json"
    try:
        meta_payload = {**record, "Metadata": metadata.get("Extra", {}), "EmbeddingLen": len(embedding)}
        stored_meta = _store_json_s3(OUTPUT_S3_BUCKET, s3_key_meta, meta_payload, compress=GZIP_UPLOAD)
        stored_text = _store_json_s3(OUTPUT_S3_BUCKET, s3_key_text, {"text": text[:100000]}, compress=GZIP_UPLOAD)  # limit to 100k for safety
        if not stored_meta or not stored_text:
            logger.warning("Armazenamento S3 parcial/falhou para %s/%s", case_id, document_id)
            _log_audittrail("s3_store", tenant, case_id, document_id, "partial_failure", {"meta": stored_meta, "text": stored_text})
    except Exception:
        logger.exception("Erro durante upload para S3")
        _log_audittrail("s3_store", tenant, case_id, document_id, "error", {})

    # 5) Preparar item final para DynamoDB
    item = {
        "PK": f"{tenant}#{case_id}",
        "DocumentID": document_id,
        "TenantID": tenant,
        "CaseID": case_id,
        "ProcessType": metadata.get("ProcessType"),
        "SubType": metadata.get("SubType"),
        "Embedding": embedding,
        "S3MetaKey": s3_key_meta,
        "S3TextKey": s3_key_text,
        "UserID": metadata.get("UserID"),
        "CorrelationID": metadata.get("CorrelationID"),
        "Version": metadata.get("Version"),
        "CreatedAt": now_iso(),
        "Simulated": record.get("Simulated", False)
    }

    # 6) Escrever no DynamoDB (corpus)
    wrote = _write_ddb(CORPUS_DDB_TABLE, item)
    if not wrote:
        logger.warning("Escrita no DynamoDB falhou; marcando simulated se fail_safe")
        if fail_safe:
            item["Simulated"] = True
            _log_audittrail("ddb_store", tenant, case_id, document_id, "fallback_simulated", {})
        else:
            _log_audittrail("ddb_store", tenant, case_id, document_id, "error", {})
            return {"status": "error", "message": "DynamoDB write failed"}

    # 7) Registro de auditoria final
    _log_audittrail("ingest", tenant, case_id, document_id, "ok", {"s3_meta": s3_key_meta, "s3_text": s3_key_text, "ddb_written": wrote})

    # 8) Retorno padrão para StepFunction / caller
    return {
        "status": "ok",
        "TenantID": tenant,
        "CaseID": case_id,
        "DocumentID": document_id,
        "S3MetaKey": s3_key_meta,
        "S3TextKey": s3_key_text,
        "EmbeddingLen": len(embedding),
        "Simulated": item.get("Simulated", False),
        "Timestamp": now_iso()
    }

# -----------------------------
# WRAPPER: ingest_event_2ste (compatibilidade 2STE)
# -----------------------------
def ingest_event_2ste(event: Dict[str, Any], context: Optional[Any] = None) -> Dict[str, Any]:
    """
    Wrapper que recebe o evento 2STE (integração externa), sanitiza e chama ingest_document.
    - Se houver 'Text' no evento, usa diretamente
    - Se houver S3Bucket+S3Key, tenta baixar texto (se for texto). Caso contrário, assume que OCR foi executado previamente.
    - Retorna estrutura compatível com o fluxo Step Functions
    """
    try:
        # Sanitizar metadados (lança ValueError se campos obrigatórios faltarem)
        metadata = _sanitize_metadata(event)
    except Exception as e:
        logger.exception("Evento 2STE inválido: %s", e)
        return {"status": "error", "message": f"Invalid 2STE event: {str(e)}"}

    # Obter texto: primeiro preferir campo 'Text' no event; senão tentar S3
    text = event.get("Text") or event.get("TextExtracted") or event.get("text")
    if not text:
        sb = metadata.get("S3Bucket")
        sk = metadata.get("S3Key")
        if sb and sk:
            try:
                obj = s3.get_object(Bucket=sb, Key=sk)
                raw = obj["Body"].read()
                try:
                    text = raw.decode("utf-8")
                except Exception:
                    text = raw.decode("latin-1", errors="ignore")
            except ClientError:
                logger.exception("Falha ao baixar texto do S3 fornecido no evento 2STE")
                text = ""
        else:
            logger.info("Nenhum texto ou S3 informado no evento 2STE; assumindo texto vazio")

    # Chamar ingest_document com modo resiliente
    try:
        result = ingest_document(metadata, text or "", fail_safe=True)
        return result
    except Exception:
        logger.exception("Erro crítico em ingest_event_2ste; retornando simulated fallback")
        # fallback final: retornar registro simulado minimal
        simulated_doc_id = metadata.get("DocumentID") or f"SIM-{int(time.time())}"
        simulated_result = {
            "status": "ok",
            "TenantID": metadata.get("TenantID"),
            "CaseID": metadata.get("CaseID"),
            "DocumentID": simulated_doc_id,
            "S3MetaKey": None,
            "S3TextKey": None,
            "EmbeddingLen": 0,
            "Simulated": True,
            "Timestamp": now_iso()
        }
        _log_audittrail("ingest", metadata.get("TenantID"), metadata.get("CaseID"), simulated_doc_id, "fallback_simulated", {"note": "critical_failure"})
        return simulated_result

# -----------------------------
# LAMBDA HANDLER (entrypoint)
# -----------------------------
def lambda_handler(event: Dict[str, Any], context: Optional[Any] = None) -> Dict[str, Any]:
    """
    Handler exposto para invocação Lambda / Step Functions.
    - aceita diretamente payload 2STE ou uma chamada programática (tenant/case/text)
    """
    logger.info("TOOL_Corpus_v5 invoked (keys: %s)", list(event.keys()))
    # suportar body como string JSON (API Gateway)
    if isinstance(event, str):
        try:
            payload = json.loads(event)
        except Exception:
            payload = {"error": "invalid payload"}
    else:
        payload = event

    # Se o payload tiver 'Mode':'batch' ou 'Documents', é possível processar múltiplos (impl. futura)
    # Aqui, tratamos caso único
    try:
        return ingest_event_2ste(payload, context)
    except Exception as e:
        logger.exception("Erro geral no handler: %s", e)
        # retorno seguro com simulated fallback
        return {"status": "error", "message": str(e)}

# -----------------------------
# TEST LOCAL (executável)
# -----------------------------
if __name__ == "__main__":
    # evento de exemplo seguindo o "Parâmetros de saída para Event 2STE.txt"
    sample_event = {
        "TenantID": "TJ-SP",
        "CaseID": "CASE-2025-123",
        "ProcessType": "Judicial",
        "SubType": "Sentença",
        "S3Bucket": "",  # preencher se quiser testar S3 fetch
        "S3Key": "",
        "DocumentID": "DOC-0001",
        "UserID": "u123",
        "Metadata": {"origin": "INTEGRATION_EXTERNA", "source": "upload"},
        "Text": "O autor alega cobrança indevida pelo banco, pleiteando restituição..."
    }
    out = lambda_handler(sample_event, None)
    print(json.dumps(out, ensure_ascii=False, indent=2))
