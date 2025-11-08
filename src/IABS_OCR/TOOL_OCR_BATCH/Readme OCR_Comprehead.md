**Arquitetura sugerida**

**TOOL_OCRBatch.py**

Dispara via Lambda ou Step Functions Map.

Recebe documentos do S3 (evento PUT ou batch).

Processa OCR (Textract real ou mock).

Salva o texto OCR no S3DocCru (ocrizado.txt).

Atualiza DynamoDB com ponteiro ExtractedTextS3.

Registra auditoria no QLDB (PROCESS_START / PROCESS_END).

Ao finalizar, o evento S3 do ocrizado.txt dispara o Comprehend Lambda.

**iabs_Comprehend.py**

Trigger: evento S3 PUT (ocrizado.txt) gerado pelo OCR.

Lê o OCR do S3DocCru.

Executa NLP com Comprehend real ou mock.

Salva resultado no S3DocCru (comprehend.json).

Atualiza DynamoDB com ponteiro ComprehendS3Uri e hash.

Registra auditoria no QLDB (PROCESS_START / PROCESS_END).

🔹 Benefícios

Totalmente desacoplado: cada Lambda faz sua função.

Assíncrono e escalável: processa múltiplos documentos em paralelo.

Auditoria completa: pré e pós processamento, hash e timestamps no QLDB.

Resiliência: falha em OCR ou Comprehend não bloqueia o outro módulo.

🔹 Código integrado (esqueleto final)

 TOOL_OCRBatch.py e iabs_Comprehend.py prontos para Lambda, com:

Trigger por evento S3 (ocrizado.txt) para Comprehend.

Mock Textract/Comprehend quando indisponíveis.

Persistência em S3DocCru e DynamoDB.

Auditoria em QLDB (PROCESS_START / PROCESS_END).

**código:**



**TOOL_OCRBatch:** batch ou documento único, grava OCR em S3DocCru, atualiza DynamoDB e audita no QLDB.

**iabs_Comprehend:** dispara via evento S3 do OCR, processa Comprehend real ou mock, grava resultado em S3DocCru e atualiza DynamoDB, também audita no QLDB.

**Fallback mock:** caso Textract ou Comprehend não estejam disponíveis, gera textos ou análises simuladas.

**Auditoria QLDB:** registra PROCESS_START e PROCESS_END para OCR e Comprehend, com timestamps e detalhes de falha.