Como ficou:

Registro pré-processamento (PRE_ORIGINAL) → guarda o documento cru.

Registro pós-processamento (POST_OCR) → guarda OCR_Text + link para JSON bruto salvo em S3.

DynamoDB diferencia os dois via campo RecordType.

S3 mantém 2 versões:

Original no bucket S3DocCru.

Resultado bruto do Textract em S3DocOCR (ou prefixo ocr-results/).

**Boas práticas aplicadas:**

Auditoria imutável → cada execução gera PROCESS_START e PROCESS_END no QLDB.

ExecutionID → garante rastreabilidade entre início e fim.

Status → STARTED, SUCCESS, FAILED.

DynamoDB + S3 continuam armazenando dados operacionais, enquanto QLDB armazena auditoria.

Textract com fallback → OCR real quando disponível, mock se indisponível.