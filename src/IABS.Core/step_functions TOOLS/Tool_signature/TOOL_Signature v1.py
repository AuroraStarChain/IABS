#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Tool_Signature V1.py - Assinador de Token Ricardian (segunda assinatura)
Versão: integrada com suporte a ICP-Brasil (CloudHSM), KMS, PEM local e registro em QLDB.
Comentado linha-a-linha em Português.

INSTRUÇÕES DE CONFIGURAÇÃO (defina como VARIÁVEIS DE AMBIENTE no Lambda / StepFunction ou no ambiente de execução):
- SIGN_MODE               : modo de assinatura. Valores possíveis: "KMS", "PEM", "CLOUDHSM", "OFFLINE"
- KMS_KEY_ID              : ARN ou ID da chave assimétrica no AWS KMS (usado quando SIGN_MODE="KMS")
- KMS_SIGNING_ALGORITHM   : algoritmo de assinatura KMS (ex: "RSASSA_PKCS1_V1_5_SHA_256" ou "ECDSA_SHA_256")
- PEM_KEY_S3_BUCKET       : (opcional) bucket S3 onde está o pem (se usar PEM e armazenar em S3)
- PEM_KEY_S3_KEY          : (opcional) key S3 do PEM privado (se usar PEM e armazenar em S3)
- PEM_PASSPHRASE_SECRET  : (opcional) ARN do segredo no AWS Secrets Manager com passphrase do PEM (se aplicável)
- CLOUDHSM_LIB_PATH       : caminho para a biblioteca PKCS#11 do CloudHSM (ex: /opt/cloudhsm/lib/libcloudhsm_pkcs11.so)
- CLOUDHSM_USER_PIN       : PIN do usuário HSM (melhor armazenar em Secrets Manager e passar somente via env var segura)
- CLOUDHSM_KEY_LABEL      : rótulo da chave no HSM a ser usada para assinatura
- QLDB_LEDGER             : nome do ledger QLDB para registrar metadados da assinatura
- TOOL_SIGNATURE_VALIDATOR_ARN : ARN da lambda Tool_Signature_Validator (opcional - para validação pós-assinatura)
- OFFLINE_MODE            : "true" ou "false" — modo de testes (gera assinatura fake)

OBSERVAÇÕES IMPORTANTES:
- A integração com CloudHSM exige que a função Lambda seja configurada dentro da VPC que tem acesso ao cluster CloudHSM (cliente CloudHSM) e que a biblioteca PKCS#11 esteja presente no ambiente.
- Para produção com ICP-Brasil, preferível usar CloudHSM + módulo PKCS#11 para manter chave privada segura e atender requisitos de certificação.
- KMS suporta chaves assimétricas e é mais simples de integrar (mas pode não atender requisitos específicos de ICP-Brasil).
- Nunca armazene passphrases ou PINs em código. Use AWS Secrets Manager e permissões IAM restritas.
"""

import os
import json
import base64
import uuid
import boto3
import logging
from datetime import datetime
from botocore.exceptions import ClientError

# Logger básico
logging.basicConfig()
log = logging.getLogger("Tool_Signature")
log.setLevel(logging.INFO)

# ------------------------
# Clientes AWS
# ------------------------
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
kms = boto3.client("kms", region_name=AWS_REGION)                      # KMS para assinatura com chave assimétrica
s3 = boto3.client("s3", region_name=AWS_REGION)                        # S3 para carregar PEM caso necessário
secrets = boto3.client("secretsmanager", region_name=AWS_REGION)       # Secrets Manager para passphrases / PINs
lambda_client = boto3.client("lambda", region_name=AWS_REGION)         # Invocar validator ou TOOL_Corpus
qldb = boto3.client("qldb-session", region_name=AWS_REGION)            # Placeholder QLDB (usar driver em produção)

# ------------------------
# Variáveis de ambiente (campos de controle de assinatura)
# ------------------------
SIGN_MODE = os.getenv("SIGN_MODE", "OFFLINE")  # KMS | PEM | CLOUDHSM | OFFLINE
KMS_KEY_ID = os.getenv("KMS_KEY_ID", "")
KMS_SIGNING_ALGORITHM = os.getenv("KMS_SIGNING_ALGORITHM", "RSASSA_PKCS1_V1_5_SHA_256")
PEM_KEY_S3_BUCKET = os.getenv("PEM_KEY_S3_BUCKET", "")
PEM_KEY_S3_KEY = os.getenv("PEM_KEY_S3_KEY", "")
PEM_PASSPHRASE_SECRET = os.getenv("PEM_PASSPHRASE_SECRET", "")  # ARN do segredo no Secrets Manager
CLOUDHSM_LIB_PATH = os.getenv("CLOUDHSM_LIB_PATH", "")          # caminho para lib PKCS#11 (se aplicável)
CLOUDHSM_USER_PIN = os.getenv("CLOUDHSM_USER_PIN", "")          # preferível vir de Secrets Manager
CLOUDHSM_KEY_LABEL = os.getenv("CLOUDHSM_KEY_LABEL", "")
QLDB_LEDGER = os.getenv("QLDB_LEDGER", "IABS_AuditLedger")
TOOL_SIGNATURE_VALIDATOR_ARN = os.getenv("TOOL_SIGNATURE_VALIDATOR_ARN", "")
OFFLINE_MODE = os.getenv("OFFLINE_MODE", "false").lower() == "true"

# ------------------------
# Helpers
# ------------------------
def now_iso():
    """Retorna timestamp ISO UTC."""
    return datetime.utcnow().isoformat() + "Z"

def generate_correlation_id():
    """Gera um correlation id único."""
    return str(uuid.uuid4())

# ------------------------
# Função: carregar PEM do S3
# ------------------------
def load_pem_from_s3(bucket, key):
    """Carrega objeto PEM do S3 e retorna bytes."""
    log.info(f"Carregando PEM de s3://{bucket}/{key}")
    resp = s3.get_object(Bucket=bucket, Key=key)
    return resp["Body"].read()

# ------------------------
# Função: obter segredo do Secrets Manager
# ------------------------
def get_secret(secret_arn):
    """Retorna string do segredo do Secrets Manager; trata JSON se necessário."""
    if not secret_arn:
        return None
    try:
        resp = secrets.get_secret_value(SecretId=secret_arn)
        if "SecretString" in resp:
            return resp["SecretString"]
        # se for binário, retornamos base64
        return resp.get("SecretBinary")
    except ClientError as e:
        log.error(f"Erro ao obter segredo {secret_arn}: {e}")
        return None

# ------------------------
# Função: assinatura OFFLINE (teste)
# ------------------------
def sign_offline_fake(token_bytes: bytes):
    """
    Gera 'assinatura' fake para testes locais. Retorna assinatura base64 e metadata.
    NUNCA usar em produção.
    """
    signature = base64.b64encode(b"FAKE_SIGNATURE:" + token_bytes).decode("utf-8")
    meta = {"method": "OFFLINE_FAKE", "timestamp": now_iso()}
    return signature, meta

# ------------------------
# Função: assinatura com PEM (OpenSSL local)
# ------------------------
def sign_with_pem(token_bytes: bytes, pem_bytes: bytes, passphrase: str = None):
    """
    Assina com chave privada PEM em memória.
    OBS: para ambientes Lambda, é comum salvar temporariamente o PEM em /tmp e invocar openssl,
    ou usar bibliotecas Python como cryptography (preferível).
    Aqui implementamos com cryptography se disponível.
    """
    try:
        from cryptography.hazmat.primitives import hashes
        from cryptography.hazmat.primitives.asymmetric import padding
        from cryptography.hazmat.primitives import serialization
        from cryptography.hazmat.backends import default_backend

        # Carrega chave privada PEM (com/sans passphrase)
        if passphrase:
            pass_bytes = passphrase.encode("utf-8")
        else:
            pass_bytes = None

        private_key = serialization.load_pem_private_key(pem_bytes, password=pass_bytes, backend=default_backend())

        # Assina usando SHA256 + PKCS1v15 (ajustar conforme necessidade)
        sig = private_key.sign(
            token_bytes,
            padding.PKCS1v15(),
            hashes.SHA256()
        )

        signature_b64 = base64.b64encode(sig).decode("utf-8")
        meta = {"method": "PEM", "alg": "RSASSA_PKCS1_V1_5_SHA_256", "timestamp": now_iso()}
        return signature_b64, meta

    except Exception as e:
        log.error(f"Falha na assinatura com PEM: {e}")
        raise

# ------------------------
# Função: assinatura com KMS (AWS KMS - chaves assimétricas)
# ------------------------
def sign_with_kms(token_bytes: bytes, key_id: str, signing_algorithm: str):
    """
    Usa AWS KMS para assinar dados com chave assimétrica.
    KMS realiza assinatura e devolve bytes da assinatura.
    """
    try:
        log.info(f"Assinando com KMS KeyId={key_id} alg={signing_algorithm}")
        resp = kms.sign(
            KeyId=key_id,
            Message=token_bytes,
            MessageType='RAW',                 # RAW = assinamos bytes brutos
            SigningAlgorithm=signing_algorithm
        )
        signature = resp['Signature']
        signature_b64 = base64.b64encode(signature).decode("utf-8")
        meta = {
            "method": "KMS",
            "key_id": key_id,
            "signing_algorithm": signing_algorithm,
            "signature_algorithm": signing_algorithm,
            "kms_response": {"signature_length": len(signature)},
            "timestamp": now_iso()
        }
        return signature_b64, meta
    except Exception as e:
        log.error(f"Erro ao assinar com KMS: {e}")
        raise

# ------------------------
# Função: assinatura com CloudHSM (ICP-Brasil)
# ------------------------
def sign_with_cloudhsm(token_bytes: bytes, pkcs11_lib_path: str, user_pin: str, key_label: str):
    """
    Exemplo de integração com CloudHSM via PKCS#11.
    REQUISITOS:
      - biblioteca PKCS#11 disponível no caminho pkcs11_lib_path
      - cliente CloudHSM configurado (nss, pkcs11, etc)
      - Lambda configurada em VPC com acesso ao cluster CloudHSM
    IMPLEMENTAÇÃO:
      - Este método é um esqueleto. Em produção, usar PyKCS11 ou subprocess com openssl + engine pkcs11.
    """
    try:
        # Tentar importar PyKCS11 (não disponível por padrão no Lambda)
        try:
            import PyKCS11
        except Exception:
            log.warning("PyKCS11 não disponível; este é um placeholder. Em produção, instale PyKCS11 ou use openssl+engine.")
            raise RuntimeError("PyKCS11 não disponível no ambiente de execução")

        # Inicialização do PKCS11
        pkcs11 = PyKCS11.PyKCS11Lib()
        pkcs11.load(pkcs11_lib_path)

        # Abre sessão no HSM (usa slot 0 por simplicidade; ajustar conforme ambiente)
        slots = pkcs11.getSlotList(tokenPresent=True)
        if not slots:
            raise RuntimeError("Nenhum slot PKCS#11 disponível")
        slot = slots[0]
        session = pkcs11.openSession(slot, PyKCS11.CKF_SERIAL_SESSION | PyKCS11.CKF_RW_SESSION)
        session.login(user_pin)

        # Buscar objeto de chave privada por label
        priv_keys = session.findObjects([(PyKCS11.CKA_LABEL, key_label), (PyKCS11.CKA_CLASS, PyKCS11.CKO_PRIVATE_KEY)])
        if not priv_keys:
            raise RuntimeError(f"Chave com label '{key_label}' não encontrada no HSM")
        priv = priv_keys[0]

        # Assinatura (dependendo do mecanismo disponível: ex. CKM_RSA_PKCS ou CKM_ECDSA)
        # Exemplo com RSA PKCS#1 v1.5 + SHA256:
        mech = PyKCS11.Mechanism(PyKCS11.CKM_SHA256_RSA_PKCS, None)
        signature = bytes(session.sign(priv, token_bytes, mech))

        # Logout e finalização
        session.logout()
        session.closeSession()

        signature_b64 = base64.b64encode(signature).decode("utf-8")
        meta = {"method": "CLOUDHSM", "key_label": key_label, "timestamp": now_iso()}
        return signature_b64, meta

    except Exception as e:
        log.error(f"Erro CloudHSM signing: {e}")
        raise

# ------------------------
# Função: registrar metadados da assinatura no QLDB (placeholder)
# ------------------------
def log_signature_to_qldb(signature_metadata: dict):
    """
    Registra metadados da assinatura em QLDB.
    OBS: Em produção, usar driver QLDB (amazon-qldb-driver-python) para transações ACID.
    Aqui apenas imprimimos e simulamos log.
    """
    record = {
        "Tool": "Tool_Signature",
        "SignatureMetadata": signature_metadata,
        "LoggedAt": now_iso()
    }
    # Placeholder: print (substituir por chamada ao driver QLDB / insert)
    log.info("[QLDB LOG] " + json.dumps(record, ensure_ascii=False))
    return True

# ------------------------
# Função: chamar o validador de assinatura (Tool_Signature_Validator)
# ------------------------
def invoke_signature_validator(payload: dict):
    """
    Invoca lambda Tool_Signature_Validator para validar assinatura (opcional).
    Retorna o payload de validação (se houver) ou None em falha.
    """
    if not TOOL_SIGNATURE_VALIDATOR_ARN:
        log.info("TOOL_SIGNATURE_VALIDATOR_ARN não configurado; pulando validação externa.")
        return None
    try:
        resp = lambda_client.invoke(
            FunctionName=TOOL_SIGNATURE_VALIDATOR_ARN,
            InvocationType="RequestResponse",
            Payload=json.dumps(payload).encode("utf-8")
        )
        resp_payload = json.loads(resp["Payload"].read())
        return resp_payload
    except Exception as e:
        log.error(f"Erro ao invocar validator: {e}")
        return None

# ------------------------
# Função: construir token ricardian canônico (se necessário)
# ------------------------
def build_ricardian_token(payload: dict):
    """
    Constrói o token Ricardian canônico (string) a partir do payload JSON.
    A canonicalização deve ser determinística para garantir assinaturas verificáveis.
    """
    # Ordena chaves de forma consistente e remove espaços desnecessários
    canonical = json.dumps(payload, ensure_ascii=False, separators=(',', ':'), sort_keys=True)
    return canonical.encode("utf-8")

# ------------------------
# Handler principal (Lambda)
# ------------------------
def lambda_handler(event, context):
    """
    Handler Lambda principal.
    Espera evento contendo:
      - CaseID, TenantID, DocumentID, Payload (token ricardian ou dados para geração)
      - (opcional) sign_mode, kms_key_id, pem_key_s3_bucket/key, cloudhsm params (podem vir por env vars)
    Retorna: assinatura base64, metadata da assinatura, e campos 2STE relevantes.
    """
    correlation_id = generate_correlation_id()
    timestamp = now_iso()

    try:
        log.info("Evento recebido para assinatura")
        # Leitura de parâmetros do evento (prioriza evento, se não usa env vars)
        case_id = event.get("CaseID")
        tenant_id = event.get("TenantID")
        document_id = event.get("DocumentID")
        # Payload pode ser o token Ricardian já montado (string/JSON) ou um objeto para montar
        payload = event.get("Payload") or event.get("payload")
        # Permite override do modo via evento
        sign_mode = event.get("sign_mode", os.getenv("SIGN_MODE", SIGN_MODE))
        kms_key_id = event.get("kms_key_id", KMS_KEY_ID)
        kms_signing_algorithm = event.get("kms_signing_algorithm", KMS_SIGNING_ALGORITHM)
        pem_bucket = event.get("pem_key_s3_bucket", PEM_KEY_S3_BUCKET)
        pem_key = event.get("pem_key_s3_key", PEM_KEY_S3_KEY)
        pem_pass_secret = event.get("pem_passphrase_secret", PEM_PASSPHRASE_SECRET)
        cloudhsm_lib = event.get("cloudhsm_lib_path", CLOUDHSM_LIB_PATH)
        cloudhsm_pin = event.get("cloudhsm_user_pin", CLOUDHSM_USER_PIN)
        cloudhsm_label = event.get("cloudhsm_key_label", CLOUDHSM_KEY_LABEL)
        offline_flag = event.get("offline", False) or OFFLINE_MODE

        # Validacões basicas
        if not payload:
            raise ValueError("Campo 'Payload' obrigatorio (token Ricardian)")

        # Se payload for dict, montar token canônico; se for string, assumir já canônico
        if isinstance(payload, dict):
            token_bytes = build_ricardian_token(payload)
            ricardian_payload = payload
        else:
            # já é string/bytes
            if isinstance(payload, str):
                token_bytes = payload.encode("utf-8")
            elif isinstance(payload, bytes):
                token_bytes = payload
            else:
                raise ValueError("Payload em formato inválido")
            # tentamos desserializar para metadados, se possível
            try:
                ricardian_payload = json.loads(payload) if isinstance(payload, str) else {}
            except Exception:
                ricardian_payload = {}

        # Escolha do mecanismo de assinatura
        signature_b64 = None
        signature_meta = {}

        if offline_flag or sign_mode.upper() == "OFFLINE":
            # Modo de teste: gera assinatura falsa (não confiavel juridicamente)
            signature_b64, signature_meta = sign_offline_fake(token_bytes)
        elif sign_mode.upper() == "KMS":
            # Assinatura via AWS KMS (chave assimétrica configurada)
            if not kms_key_id:
                raise ValueError("KMS_KEY_ID não configurado para SIGN_MODE=KMS")
            signature_b64, signature_meta = sign_with_kms(token_bytes, kms_key_id, kms_signing_algorithm)
        elif sign_mode.upper() == "PEM":
            # Assinatura usando chave PEM carregada do S3 (ou passada inline)
            if not pem_bucket or not pem_key:
                raise ValueError("PEM_KEY_S3_BUCKET e PEM_KEY_S3_KEY devem ser fornecidos para SIGN_MODE=PEM")
            pem_bytes = load_pem_from_s3(pem_bucket, pem_key)
            passphrase = None
            if pem_pass_secret:
                # obter passphrase do Secrets Manager
                sec = get_secret(pem_pass_secret)
                if sec:
                    # se o segredo for JSON, esperar {"passphrase":"..."}
                    try:
                        sec_json = json.loads(sec)
                        passphrase = sec_json.get("passphrase")
                    except Exception:
                        passphrase = sec
            signature_b64, signature_meta = sign_with_pem(token_bytes, pem_bytes, passphrase)
        elif sign_mode.upper() == "CLOUDHSM":
            # Assinatura com CloudHSM via PKCS#11 (modo ICP-Brasil)
            if not cloudhsm_lib or not cloudhsm_pin or not cloudhsm_label:
                raise ValueError("CLOUDHSM_LIB_PATH, CLOUDHSM_USER_PIN e CLOUDHSM_KEY_LABEL são obrigatorios para SIGN_MODE=CLOUDHSM")
            signature_b64, signature_meta = sign_with_cloudhsm(token_bytes, cloudhsm_lib, cloudhsm_pin, cloudhsm_label)
        else:
            raise ValueError(f"Modo de assinatura desconhecido: {sign_mode}")

        # Monta metadados da assinatura para auditoria
        signature_record = {
            "CaseID": case_id,
            "TenantID": tenant_id,
            "DocumentID": document_id,
            "SignMode": sign_mode,
            "Signature": signature_b64,
            "SignatureMeta": signature_meta,
            "RicardianPayload": ricardian_payload,
            "Timestamp": timestamp,
            "CorrelationID": correlation_id
        }

        # Log em QLDB (placeholder)
        try:
            log_signature_to_qldb(signature_record)
        except Exception as e:
            log.error(f"Falha ao registrar QLDB: {e}")

        # Opcional: invoca validador de assinatura
        validator_result = None
        try:
            validator_payload = {
                "DocumentID": document_id,
                "Signature": signature_b64,
                "Payload": ricardian_payload,
                "CorrelationID": correlation_id
            }
            validator_result = invoke_signature_validator(validator_payload)
        except Exception as e:
            log.error(f"Erro invocando validador: {e}")

        # Monta resposta compatível com Event 2STE (parcialmente enriquecida)
        response = {
            "status": "SUCCESS",
            "CaseID": case_id,
            "TenantID": tenant_id,
            "DocumentID": document_id,
            "Signature": signature_b64,
            "SignatureMeta": signature_meta,
            "ValidatorResult": validator_result,
            "SignModeUsed": sign_mode,
            "KMSKeyId": kms_key_id if sign_mode.upper() == "KMS" else None,
            "PEM_S3": {"bucket": pem_bucket, "key": pem_key} if sign_mode.upper() == "PEM" else None,
            "CloudHSM": {"lib": cloudhsm_lib, "key_label": cloudhsm_label} if sign_mode.upper() == "CLOUDHSM" else None,
            "CorrelationID": correlation_id,
            "Timestamp": timestamp
        }

        log.info("Assinatura realizada com sucesso")
        return {"statusCode": 200, "body": json.dumps(response, ensure_ascii=False)}

    except Exception as exc:
        log.error(f"Erro no processo de assinatura: {exc}")
        # Publica em SNS (se configurado) para monitoramento/alerta
        try:
            if os.getenv("TOPIC_ARN_ERRORS"):
                boto3.client("sns").publish(TopicArn=os.getenv("TOPIC_ARN_ERRORS"),
                                            Message=json.dumps({"error": str(exc), "event": event}, ensure_ascii=False))
        except Exception as _:
            log.error("Falha ao publicar erro no SNS")
        return {"statusCode": 500, "body": json.dumps({"error": str(exc)})}
