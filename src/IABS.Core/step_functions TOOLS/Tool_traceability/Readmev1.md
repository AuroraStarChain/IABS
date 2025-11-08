Tool_Traceability.py (nova versão)
🚀 Funcionais

Incluir contexto jurídico: campos opcionais ContextType (Judicial, Administrativo, Tributário) e NormReference (ex: “Lei 14.133/2021”).

Incluir versão do evento (EventVersion), para histórico e compatibilidade futura.

Registrar trilhas completas no DynamoDB com TTL configurável (ex: 180 dias).

Envio opcional para S3 como backup de JSON por evento.

Notificação SNS em caso de falha crítica ou inconsistência de hash.

⚙️ Técnicas

Implementar retry com backoff exponencial para gravação DynamoDB/S3.

Adicionar assinatura digital do log (via KMS) para garantir integridade auditável.

Suporte a DLQ (Dead Letter Queue) para eventos com erro de persistência.

📊 4. Exemplos funcionais (visão executiva)

Comparativo por contexto de aplicação do Tool_Traceability.py (nova versão)
(campos de entrada/saída + resumo funcional)