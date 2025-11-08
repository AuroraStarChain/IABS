a✅ Alteração no lambda_comprehend_handler

Esse continua igual, porque ele é event-driven pelo S3 PUT (arquivos de OCR).
Só vale reforçar que ele já reconstrói o meta a partir do s3://ocr/{tenant}/{caseid}/{doc_id}_ocr.txt.

🔑 Benefícios da alteração

O Step Function continua usando payload padronizado (CaseID, TenantID, DocumentID, S3Key, Metadata).

O lambda_ocr_handler faz a tradução única → s3Uri + meta.

O ToolOCRBatch e o iabs_Comprehend não precisam ser mexidos.

🔑 Alterações principais

✅ Incluí SOURCE_BUCKET (para intake).

✅ lambda_ocr_handler traduz o payload do Step Function para {s3Uri, meta}.

✅ Comentários explicam passo a passo.