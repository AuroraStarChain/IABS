strutura recomendada da tabela OCR_Audit
CREATE TABLE OCR_Audit;

Campos esperados em cada registro:

ExecutionID (string/UUID) → identifica uma execução única do TOOL_OCRBatch.py.

Action (string) → PROCESS_START ou PROCESS_END.

IDTenant (string) → tenant multi-tenant (ex: "TJ-SP").

IDCase (string) → ID do caso judicial ou administrativo.

IDDocument (string/UUID) → documento sendo processado.

Status (string) → STARTED, SUCCESS, FAILED.

S3Uri (string) → URI do documento original ou OCRizado.

Timestamp (number) → Epoch time em segundos.

Hash (opcional, string) → SHA256 do documento/OCR para garantir integridade.

📌 Exemplo de documento JSON no QLDB

Quando o TOOL_OCRBatch.py insere um registro, o formato no QLDB ficará assim:

Registro de início (PROCESS_START)
{
  "ExecutionID": "3b7f8c2c-1234-45de-a9fa-92d9b29d1e91",
  "Action": "PROCESS_START",
  "IDTenant": "TJ-SP",
  "IDCase": "CASE-001",
  "IDDocument": "doc-789",
  "Status": "STARTED",
  "S3Uri": "s3://bucket/originals/case001/file1.pdf",
  "Timestamp": 1737645600
}

Registro de fim (PROCESS_END)
{
  "ExecutionID": "3b7f8c2c-1234-45de-a9fa-92d9b29d1e91",
  "Action": "PROCESS_END",
  "IDTenant": "TJ-SP",
  "IDCase": "CASE-001",
  "IDDocument": "doc-789",
  "Status": "SUCCESS",
  "S3Uri": "s3://iabs-s3doccru/TJ-SP/CASE-001/doc-789/ocrizado.txt",
  "Timestamp": 1737645615,
  "Hash": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
}


**Boas práticas de auditoria no QLDB**

Registrar sempre início e fim → mesmo se falhar, o PROCESS_END deve aparecer com Status=FAILED.

ExecutionID constante → vincula os dois registros (start/end).

Hash SHA256 → garante integridade do documento ou OCR gravado em S3.

Query recomendada para rastrear execuções:

SELECT * FROM OCR_Audit WHERE ExecutionID = '3b7f8c2c-1234-45de-a9fa-92d9b29d1e91';


Auditoria centralizada → mesmo que os dados operacionais fiquem em DynamoDB, toda trilha imutável deve estar no QLDB.




Cria o ledger IABS_Ledger (se não existir).

Espera até o ledger estar ativo.

Cria a tabela OCR_Audit com índice em ExecutionID.

Insere um registro de teste PROCESS_START e um registro de teste PROCESS_END para validar a auditoria.

Vou usar o QLDB Driver Python (amazon-qldb-driver-python) porque é a forma mais prática para executar transações e commits corretamente com digest.

Como usar

Salve como init_qldb_audit.py.

Configure suas credenciais AWS (aws configure).

Execute:

python init_qldb_audit.py


O script criará:

Ledger IABS_Ledger.

Tabela OCR_Audit.

Índice em ExecutionID.

📌 Boas práticas extras

Em produção, use PermissionsMode="STANDARD" em vez de ALLOW_ALL.

Crie índices adicionais em IDTenant e IDCase se precisar buscar por tenant/caso.

Sempre commit com digest real (o exemplo usa fake_digest apenas para simplificar).