import os
import json
import base64
import hashlib
import boto3

kms = boto3.client("kms", region_name=os.getenv("AWS_REGION", "us-east-1"))

HASH_ALG_MAP = {
    "SHA256": hashlib.sha256,
    "SHA384": hashlib.sha384,
    "SHA512": hashlib.sha512
}

def _compute_digest(document: str, hash_alg: str) -> bytes:
    """Calcula digest do documento com o algoritmo pedido e retorna bytes do digest."""
    hash_alg = (hash_alg or "SHA256").upper()
    if hash_alg not in HASH_ALG_MAP:
        raise ValueError(f"Hash algorithm '{hash_alg}' não suportado. Suportados: {list(HASH_ALG_MAP.keys())}")
    h = HASH_ALG_MAP[hash_alg]()
    # document pode ser texto unicode; encode para bytes antes de hashear
    h.update(document.encode("utf-8"))
    return h.digest()

def lambda_handler(event, context):
    """
    Tool_Signature_Validator

    Event esperado (exemplos):
    - usar 'document' + 'hash_alg' + 'signature' (base64) + opcional 'key_id'
    ou
    - enviar 'digest' (hex ou base64) + 'digest_encoding' ("hex"|"base64") + 'signature' + opcional 'key_id'

    Retorno JSON:
    {
      "valid": true|false,
      "keyId": "...",
      "signingAlgorithm": "...",
      "messageType": "DIGEST" | "RAW",
      "detail": "...",
      "kms_response": { ... }  # opcional, bruto da AWS
    }
    """
    try:
        # Modo offline para testes locais (não usa KMS)
        if os.getenv("OFFLINE_MODE", "false").lower() == "true":
            # Simulação: aceita qualquer signature que decodifique de base64 e retorne válido True
            sig_b64 = event.get("signature")
            try:
                _ = base64.b64decode(sig_b64)
                return {
                    "statusCode": 200,
                    "body": json.dumps({
                        "valid": True,
                        "keyId": event.get("key_id", os.getenv("DEFAULT_KMS_KEY_ID", "offline-simulado")),
                        "signingAlgorithm": event.get("signing_algorithm", "RSASSA_PSS_SHA_256"),
                        "messageType": "SIMULATED",
                        "detail": "OFFLINE_MODE=true — resultado simulado (válido)."
                    }, ensure_ascii=False)
                }
            except Exception as e:
                return {"statusCode": 400, "body": json.dumps({"error": f"Assinatura inválida base64: {e}"})}

        # leitura de parâmetros
        signature_b64 = event.get("signature")
        if not signature_b64:
            return {"statusCode": 400, "body": json.dumps({"error": "Campo 'signature' (base64) é obrigatório."})}

        key_id = event.get("key_id") or os.getenv("DEFAULT_KMS_KEY_ID")
        signing_algorithm = event.get("signing_algorithm")  # Ex: "RSASSA_PSS_SHA_256" ou "ECDSA_SHA_256"
        if not signing_algorithm:
            return {"statusCode": 400, "body": json.dumps({"error": "Campo 'signing_algorithm' é obrigatório. Ex: RSASSA_PSS_SHA_256 ou ECDSA_SHA_256"})}

        # Preparar Message / Digest
        if "document" in event:
            document = event["document"]
            hash_alg = event.get("hash_alg", "SHA256")
            digest_bytes = _compute_digest(document, hash_alg)
            message = digest_bytes
            message_type = "DIGEST"
        elif "digest" in event:
            digest = event["digest"]
            enc = event.get("digest_encoding", "hex").lower()
            if enc == "hex":
                message = bytes.fromhex(digest)
            elif enc == "base64":
                message = base64.b64decode(digest)
            else:
                return {"statusCode": 400, "body": json.dumps({"error": "digest_encoding deve ser 'hex' ou 'base64'"})}
            message_type = "DIGEST"
        else:
            return {"statusCode": 400, "body": json.dumps({"error": "Enviar 'document' ou 'digest'."})}

        # decodifica assinatura
        try:
            signature_bytes = base64.b64decode(signature_b64)
        except Exception as e:
            return {"statusCode": 400, "body": json.dumps({"error": f"Assinatura inválida base64: {e}"})}

        # chama KMS Verify
        params = {
            "KeyId": key_id,
            "Message": message,
            "Signature": signature_bytes,
            "SigningAlgorithm": signing_algorithm,
            "MessageType": message_type  # "DIGEST"
        }

        # Se KeyId não fornecido, deixamos o boto3 lançar erro claro
        kms_response = kms.verify(**params)

        valid = kms_response.get("SignatureValid", False)

        body = {
            "valid": valid,
            "keyId": key_id,
            "signingAlgorithm": signing_algorithm,
            "messageType": message_type,
            "kms_response": {k: v for k, v in kms_response.items() if k != "ResponseMetadata"},
        }

        return {"statusCode": 200, "body": json.dumps(body, default=str, ensure_ascii=False)}

    except Exception as e:
        return {"statusCode": 500, "body": json.dumps({"error": str(e)})}
# Fim do arquivo Tool_Signature_Validator.py