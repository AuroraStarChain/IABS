"""
Executar este script em um ambiente com credenciais AWS que possam usar kms:Sign com uma chave assimétrica (KeySpec como RSA_2048 ou ECC_NIST_P256) e KeyUsage: SIGN_VERIFY.

sign_test.py

Gera assinatura do texto usando KMS Sign e imprime base64 do signature.
Uso:
  python sign_test.py --key-id arn:aws:kms:...:key/.... --text "mensagem de teste" --alg RSASSA_PSS_SHA_256

Retorno: imprime JSON com fields: digest(hex), signature_base64
"""
import argparse
import base64
import hashlib
import boto3

HASH_MAP = {
    "RSASSA_PSS_SHA_256": ("SHA256", hashlib.sha256),
    "RSASSA_PSS_SHA_384": ("SHA384", hashlib.sha384),
    "RSASSA_PSS_SHA_512": ("SHA512", hashlib.sha512),
    "ECDSA_SHA_256": ("SHA256", hashlib.sha256),
    "ECDSA_SHA_384": ("SHA384", hashlib.sha384),
    "ECDSA_SHA_512": ("SHA512", hashlib.sha512),
}

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--key-id", required=True)
    p.add_argument("--text", required=True)
    p.add_argument("--alg", required=True, choices=list(HASH_MAP.keys()))
    args = p.parse_args()

    kms = boto3.client("kms")

    hash_name, hash_func = HASH_MAP[args.alg]
    h = hash_func()
    h.update(args.text.encode("utf-8"))
    digest = h.digest()

    # KMS Sign with MessageType=DIGEST expects bytes of digest
    resp = kms.sign(
        KeyId=args.key_id,
        Message=digest,
        MessageType="DIGEST",
        SigningAlgorithm=args.alg
    )

    signature = resp["Signature"]
    sig_b64 = base64.b64encode(signature).decode("utf-8")
    print({
        "digest_hex": digest.hex(),
        "digest_base64": base64.b64encode(digest).decode("utf-8"),
        "signature_base64": sig_b64,
        "signing_algorithm": args.alg
    })

if __name__ == "__main__":
    main()
    # Fim do arquivo sign_test.py
# --- IGNORE ---    