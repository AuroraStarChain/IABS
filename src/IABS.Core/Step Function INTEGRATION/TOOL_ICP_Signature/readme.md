aTOOL_ICP_Signature_v2.py completo, pronto para deploy em AWS Lambda (handler = lambda_handler).
Implementa: validação de evento, idempotência atômica no DynamoDB, auditoria, retries com backoff exponencial e jitter, DLQ (SQS), modo de simulação local (LOCAL_SIMULATE=true) e logs estruturados.

Notas operacionais (resumo rápido)

IAM: role da Lambda precisa de dynamodb:PutItem e dynamodb:GetItem (tabela DDB_TABLE, AUDIT_TABLE) e sqs:SendMessage para DLQ_URL (se configurada).

DynamoDB: DDB_TABLE pode usar RequestId como PK. A tabela AUDIT_TABLE (opcional) para logs detalhados.

DLQ: configurar DLQ_URL como SQS para reprocessamento manual ou automático por outro workflow.

Produção: substituir simulate_icp_signature por integração real com módulo de assinatura (HSM/ICP-BR) e ajustar TTL/retentiva em DDB.

TOOL_ICP_Signature_v3
| Recurso                              | Descrição                                                                                       |
| ------------------------------------ | ----------------------------------------------------------------------------------------------- |
| 🧾 **Assinatura real ICP-Brasil**    | Usa `OpenSSL` para carregar certificado `.pfx` (A1/A3) e gerar assinatura real (`SHA256-RSA`).  |
| 🔁 **Fallback automático**           | Caso o certificado falhe, módulo caia, ou senha esteja incorreta → executa assinatura simulada. |
| 🧱 **Idempotência (DynamoDB)**       | Garante que o mesmo documento não seja assinado duas vezes.                                     |
| 🧠 **Auditoria completa (DynamoDB)** | Registra TenantID, RequestID, DocumentID, modo de assinatura e tentativa.                       |
| 📨 **DLQ (SQS)**                     | Envia erro detalhado para fila em caso de falhas irrecuperáveis.                                |
| 🧩 **Modo Local**                    | `LOCAL_SIMULATE=true` permite testar sem acessar AWS ou ICP real.                               |

Dica: Para desenvolvimento local, instale com:

pip install -r requirements.txt