**3️⃣ Tabela DynamoDB para monitoramento (ToolBulkMonitor)**

Partition Key: BatchID

Sort Key: ProcessID

Campos adicionais: Status, Message, Timestamp

Isso permite criar dashboards ou relatórios por lote e por processo.

**4️⃣** Benefícios desta versão****

Monitoramento centralizado por lote (batch_id)

Bulk processing paralelo usando Step Function Map State

Retries automáticos e envio de falhas para DLQ

Ingest automático na KB para processos bem-sucedidos

Logging detalhado para cada processo e cada lote

Resumo do batch com status success ou partial_error