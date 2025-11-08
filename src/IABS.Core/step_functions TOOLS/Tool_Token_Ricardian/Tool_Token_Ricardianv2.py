#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Tool_Token_Ricardianv2 - Versão compatível com 2STE
Inclui suporte a WorkflowARN, ConfigSource, Version, AgentTrace e Timestamp externo.
Comentado em português linha a linha.
"""

# =========================
# Imports necessários
# =========================
import os               # Manipulação de variáveis de ambiente
import json             # Serialização/deserialização de JSON
import logging          # Logs estruturados
import uuid             # Geração de identificadores únicos
import hashlib          # Hash SHA256
import base64           # Codificação Base64
import time             # Medição de tempo e delays
from datetime import datetime   # Datas e timestamps
from urllib.parse import urlparse  # Parse de URIs
import boto3            # SDK AWS
from botocore.exceptions import ClientError   # Tratamento de exceções AWS

# =========================
# Configuração de logger
# =========================
logger = logging.getLogger()     # Cria instância de logger
logger.setLevel(logging.INFO)    # Define nível padrão de log

# =========================
# Inicialização de clientes AWS
# =========================
s3 = boto3.client("s3")                 # Cliente para acesso ao Amazon S3
dynamodb = boto3.resource("dynamodb")   # Cliente para tabelas DynamoDB
kms = boto3.client("kms")               # Cliente para AWS KMS (assinatura)
cloudwatch = boto3.client('cloudwatch') # Cliente para métricas no CloudWatch

# =========================
# Variáveis de ambiente
# =========================
DDB_TABLE = os.getenv("DDB_TABLE", "")             # Nome da tabela DynamoDB para documentos
AUDIT_TABLE = os.getenv("AUDIT_TABLE", "")         # Nome da tabela DynamoDB para auditoria
TOKEN_BUCKET = os.getenv("TOKEN_BUCKET", "")       # Bucket S3 para salvar tokens
DEFAULT_BUCKET = os.getenv("DEFAULT_BUCKET", "")   # Bucket padrão caso evento não informe
KMS_KEY_ID = os.getenv("KMS_KEY_ID", "")           # ID da chave KMS
MAX_DOCUMENT_SIZE_MB = int(os.getenv("MAX_DOCUMENT_SIZE_MB", "10"))  # Tamanho máximo permitido

# =========================
# Funções auxiliares
# =========================

def sanitize_input(text: str, max_length: int = 500000) -> str:
    """Sanitiza entrada removendo caracteres inválidos e limitando tamanho."""
    if not isinstance(text, str):  # Verifica se entrada é string
        raise ValueError("Input deve ser string")
    if not text.strip():           # Verifica se string não está vazia
        raise ValueError("Input não pode ser vazio")
    cleaned = ''.join(c for c in text if ord(c) >= 32 or ord(c) in [10, 13])  # Remove caracteres de controle
    return cleaned[:max_length]    # Retorna texto truncado no limite máximo

def compute_sha256_hex(data_bytes: bytes) -> str:
    """Computa hash SHA256 e retorna em hexadecimal."""
    return hashlib.sha256(data_bytes).hexdigest()

def canonical_json(obj) -> str:
    """Gera JSON canônico (ordem consistente das chaves)."""
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(',', ':'))

def fetch_text_from_s3(s3_uri: str) -> str:
    """Busca documento de texto no S3 dado uma URI s3://bucket/key"""
    bucket, key = parse_s3_uri(s3_uri)     # Extrai bucket e chave da URI
    resp = s3.get_object(Bucket=bucket, Key=key)   # Faz download do objeto
    body = resp["Body"].read()             # Lê conteúdo binário
    try:
        return body.decode("utf-8")        # Tenta decodificar UTF-8
    except UnicodeDecodeError:
        return body.decode("latin-1")      # Fallback latin-1

def parse_s3_uri(s3_uri: str) -> tuple:
    """Extrai bucket e key de uma URI S3 (s3://bucket/key)."""
    parsed = urlparse(s3_uri)              # Faz parse da URI
    return parsed.netloc, parsed.path.lstrip('/')  # Retorna bucket e chave

def save_token_to_s3(bucket: str, key: str, token_json: str) -> str:
    """Salva token no S3 como JSON e retorna a URI gerada."""
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=token_json.encode("utf-8"),
        ContentType="application/json"
    )
    return f"s3://{bucket}/{key}"  # Retorna caminho do token no S3

def sign_with_kms(canonical_bytes: bytes, key_id: str) -> tuple:
    """Assina payload com AWS KMS. Retorna assinatura base64 ou erro."""
    digest = hashlib.sha256(canonical_bytes).digest()  # Calcula digest SHA256
    try:
        resp = kms.sign(
            KeyId=key_id,                 # ID da chave
            Message=digest,               # Digest como mensagem
            MessageType="DIGEST",         # Indica que já é digest
            SigningAlgorithm="RSASSA_PKCS1_V1_5_SHA_256"  # Algoritmo usado
        )
        return base64.b64encode(resp["Signature"]).decode("utf-8"), None
    except Exception as e:
        return None, str(e)   # Retorna erro se falhar

def update_documents_table_token(doc_id: str, token_meta: dict) -> None:
    """Atualiza tabela DynamoDB de documentos com metadados do token."""
    if not DDB_TABLE:   # Se tabela não estiver configurada, não faz nada
        return
    table = dynamodb.Table(DDB_TABLE)   # Acessa tabela
    table.update_item(                  # Atualiza atributos
        Key={"IDDocument": doc_id},
        UpdateExpression="SET RicardianTokenId=:tid, RicardianTokenS3=:s3, "
                         "RicardianTokenHash=:hash, RicardianTokenStatus=:st, "
                         "RicardianTokenSignedAt=:sa",
        ExpressionAttributeValues={
            ":tid": token_meta.get("token_id"),
            ":s3": token_meta.get("s3_uri"),
            ":hash": token_meta.get("token_hash"),
            ":st": token_meta.get("status"),
            ":sa": token_meta.get("signed_at"),
        },
    )

def write_audit_log(action: str, details: dict) -> None:
    """Grava log de auditoria no DynamoDB."""
    if not AUDIT_TABLE:   # Se não configurado, ignora
        return
    table = dynamodb.Table(AUDIT_TABLE)
    log_item = {
        "AuditId": str(uuid.uuid4()),      # ID único do log
        "Action": action,                  # Ação auditada
        "Details": details,                # Detalhes do evento
        "Timestamp": datetime.utcnow().isoformat()  # Momento da auditoria
    }
    table.put_item(Item=log_item)          # Insere item no DynamoDB

# =========================
# Função principal Lambda
# =========================

def lambda_handler(event: dict, context) -> dict:
    """Handler principal para gerar Ricardian Token."""
    start_time = time.time()       # Marca início para medir duração
    response = {"status": "failed", "token_id": None}  # Resposta padrão

    try:
        # -------- Validação de parâmetros básicos --------
        tenant = sanitize_input(event.get("TenantID") or event.get("IDTenant", ""), 100)
        case_id = sanitize_input(event.get("CaseID") or event.get("IDCase", ""), 100)
        doc_id = sanitize_input(event.get("DocumentID") or event.get("IDDocument", ""), 100)

        if not tenant or not case_id or not doc_id:
            raise ValueError("TenantID, CaseID e DocumentID são obrigatórios")

        # -------- Suporte a S3 --------
        s3_bucket = event.get("S3Bucket") or DEFAULT_BUCKET   # Usa bucket do evento ou padrão
        s3_key = event.get("S3Key")                           # Chave do documento
        s3_uri = event.get("s3_uri")                          # URI completa opcional

        if s3_bucket and s3_key:      # Caso venha bucket + chave
            s3_uri = f"s3://{s3_bucket}/{s3_key}"
        elif s3_key and not s3_bucket:   # Caso venha apenas chave
            if not DEFAULT_BUCKET:
                raise ValueError("S3Key fornecido sem S3Bucket e DEFAULT_BUCKET não configurado")
            s3_uri = f"s3://{DEFAULT_BUCKET}/{s3_key}"

        # Busca texto do documento (direto ou via S3)
        document_text = event.get("document_text") or (fetch_text_from_s3(s3_uri) if s3_uri else None)
        if not document_text:
            raise ValueError("Nenhum document_text ou s3_uri válido disponível")

        document_text = sanitize_input(document_text)   # Sanitiza texto

        # -------- Timestamp --------
        timestamp_event = event.get("Timestamp") or datetime.utcnow().isoformat()

        # -------- Metadados do processo (compatíveis 2STE) --------
        process_metadata = {
            "process_type": event.get("ProcessType"),
            "sub_type": event.get("SubType"),
            "process_rules": event.get("PROCESS_TYPE_RULES"),
            "workflow_arn": event.get("WorkflowARN"),
            "config_source": event.get("ConfigSource"),
            "workflow_version": event.get("Version"),
            "agent_trace": event.get("AgentTrace"),
            "user_id": event.get("UserID"),
            "correlation_id": event.get("CorrelationID"),
            "timestamp": timestamp_event,
            "source_metadata": event.get("Metadata", {})
        }
        # Remove chaves com None
        process_metadata = {k: v for k, v in process_metadata.items() if v is not None}

        # -------- Criação do token --------
        token_id = str(uuid.uuid4())   # Gera ID único do token
        # Cabeçalho legível
        header = f"RICARDIAN TOKEN\nTenant: {tenant}\nCase: {case_id}\nDocument: {doc_id}\nTokenId: {token_id}\nGeneratedAt: {timestamp_event}\n\n"
        # Preview limitado a 2000 caracteres
        preview = document_text[:2000] + "..." if len(document_text) > 2000 else document_text
        human_readable = header + "STANDARDIZED TEXT:\n" + preview

        # Estrutura machine-readable
        machine_readable = {
            "token_id": token_id,
            "id_tenant": tenant,
            "id_case": case_id,
            "id_document": doc_id,
            "created_at": timestamp_event,
            "sections": [
                {"name": "header", "content": header},
                {"name": "preview", "content": preview},
                {"name": "full_text_hash_sha256", "content": compute_sha256_hex(document_text.encode("utf-8"))}
            ],
            "metadata": {"source_s3": s3_uri, "language": "pt-BR", "format": "ricardian-token-v2"},
            "process_metadata": process_metadata
        }

        # Gera JSON canônico e hash
        canonical = canonical_json(machine_readable).encode("utf-8")
        token_hash = compute_sha256_hex(canonical)

        # -------- Assinatura --------
        signature_b64, sig_err = None, None
        status = "SIGNED"
        if KMS_KEY_ID:   # Se chave KMS configurada
            signature_b64, sig_err = sign_with_kms(canonical, KMS_KEY_ID)
            if not signature_b64:   # Se falhar, gera mock
                status, signature_b64 = "MOCK_SIGN", base64.b64encode((token_hash + "|MOCKSIG").encode("utf-8")).decode("utf-8")
        else:
            status, signature_b64 = "MOCK_SIGN", base64.b64encode((token_hash + "|MOCKSIG").encode("utf-8")).decode("utf-8")

        # Payload do token
        token_payload = {
            "token_id": token_id,
            "human_readable": human_readable,
            "machine_readable": machine_readable,
            "token_hash": token_hash,
            "signature": {
                "algorithm": "KMS" if KMS_KEY_ID else "MOCK",
                "signature_base64": signature_b64,
                "signed_at": timestamp_event,
                "signer": KMS_KEY_ID or "MOCK"
            },
            "status": status
        }

        # -------- Persistência --------
        token_s3_uri = None
        if TOKEN_BUCKET:   # Salva token no S3 se bucket configurado
            token_s3_key = f"tokens/{tenant}/{case_id}/{doc_id}/{token_id}.json"
            token_s3_uri = save_token_to_s3(TOKEN_BUCKET, token_s3_key, json.dumps(token_payload, ensure_ascii=False, indent=2))

        # Atualiza tabela de documentos
        update_documents_table_token(doc_id, {
            "token_id": token_id,
            "s3_uri": token_s3_uri,
            "token_hash": token_hash,
            "status": status,
            "signed_at": timestamp_event
        })

        # Registra auditoria
        write_audit_log("CREATE_RICARDIAN_TOKEN", {
            "token_id": token_id,
            "id_document": doc_id,
            "id_tenant": tenant,
            "id_case": case_id,
            "status": status,
            "workflow_arn": event.get("WorkflowARN"),
            "agent_trace": event.get("AgentTrace"),
            "correlation_id": event.get("CorrelationID")
        })

        # -------- Resposta final --------
        response.update({
            "status": "ok",
            "token_id": token_id,
            "token_s3": token_s3_uri,
            "token_hash": token_hash,
            "signature": token_payload["signature"]
        })
        return response

    except Exception as e:
        # Captura erros gerais
        logger.exception("Erro ao gerar Ricardian Token")
        response.update({"status": "error", "error": str(e)})
        return response
    finally:
        # Métrica de duração
        duration = time.time() - start_time
        try:
            cloudwatch.put_metric_data(
                Namespace="IABS",
                MetricData=[{
                    "MetricName": "RicardianTokenGenerationTime",
                    "Dimensions": [{"Name": "Function", "Value": "Tool_Token_Ricardianv2"}],
                    "Value": duration,
                    "Unit": "Seconds"
                }]
            )
        except ClientError as ce:
            logger.warning(f"Falha ao enviar métrica para CloudWatch: {ce}")            