 Parametros da Assignatura ICP_Brazil
 | Campo                                | Origem recomendada                                     | Observação                                                                                  |
| ------------------------------------ | ------------------------------------------------------ | ------------------------------------------------------------------------------------------- |
| **`sign_mode`**                      | Variável de ambiente ou parâmetro do StepFunction TOOL | Define qual mecanismo será usado (`"KMS"`, `"ACM"`, `"HSM"`, `"ICP_Brasil"`).               |
| **`kms_key_id`**                     | AWS KMS (Key Management Service)                       | ID ou ARN da chave KMS usada para assinatura (caso o modo seja `KMS`).                      |
| **`pem_key_path`**                   | S3 (objeto protegido) ou AWS Secrets Manager           | Caminho para certificado/arquivo `.pem` de chave privada ICP-Brasil, se o modo for externo. |
| **`cloudhsm_key_label`** (opcional)  | AWS CloudHSM                                           | Identificador da chave no cluster HSM (se o modo for `HSM`).                                |
| **`acm_certificate_arn`** (opcional) | AWS ACM                                                | ARN do certificado digital registrado no ACM.                                               |

Lista de funções e resumo

now_iso()
➝ Retorna um timestamp UTC no formato ISO 8601 (com “Z” no final).
🔹 Usado para marcar momento da assinatura.

generate_correlation_id()
➝ Gera um UUID único para rastrear a execução (tracing/auditoria).

load_pem_from_s3(bucket, key)
➝ Carrega uma chave privada PEM diretamente de um objeto armazenado no Amazon S3.

get_secret(secret_arn)
➝ Busca um segredo no AWS Secrets Manager (ex: passphrase do PEM ou PIN do HSM).

sign_offline_fake(token_bytes)
➝ Gera uma assinatura fake (simulada) em base64.
🔹 Usado apenas para testes (OFFLINE_MODE).

sign_with_pem(token_bytes, pem_bytes, passphrase=None)
➝ Assina o token usando chave privada em formato PEM (carregada do S3).
🔹 Implementado com a biblioteca cryptography.

sign_with_kms(token_bytes, key_id, signing_algorithm)
➝ Usa o AWS KMS com chave assimétrica para assinar o token Ricardian.
🔹 Retorna assinatura em base64 + metadados da operação.

sign_with_cloudhsm(token_bytes, pkcs11_lib_path, user_pin, key_label)
➝ Integra com AWS CloudHSM via PKCS#11 para assinar o token.
🔹 Suporte a ICP-Brasil (com chaves privadas no HSM).

log_signature_to_qldb(signature_metadata)
➝ Registra os metadados da assinatura em um ledger imutável do QLDB.
🔹 Placeholder: imprime JSON (em produção deve usar driver oficial QLDB).

invoke_signature_validator(payload)
➝ Chama a função Lambda Tool_Signature_Validator para verificar se a assinatura é válida.

build_ricardian_token(payload)
➝ Constrói uma representação canônica (determinística) do token Ricardian em formato JSON, garantindo que sempre seja serializado igual para a assinatura.

lambda_handler(event, context)
➝ Função principal executada pelo StepFunction TOOL.
🔹 Fluxo completo:

Lê parâmetros (incluindo modo de assinatura).

Monta token Ricardian.

Seleciona método de assinatura (OFFLINE, KMS, PEM ou CLOUDHSM).

Registra metadados no QLDB.

Opcionalmente valida com Tool_Signature_Validator.

Retorna saída compatível com padrão 2STE (CaseID, TenantID, DocumentID, assinatura, metadados, timestamp, correlation_id).

📌 Resumindo:
O código cobre quatro modos de assinatura digital (fake, KMS, PEM e CloudHSM/ICP-Brasil), registra no QLDB para auditoria e permite validação automática com outro módulo (Tool_Signature_Validator).