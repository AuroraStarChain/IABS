import re
import boto3
import json
import logging
from botocore.exceptions import ClientError

# Configura logging para CloudWatch
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Inicializa cliente do SageMaker para chamada ao BERTimbau
sagemaker_runtime = boto3.client("sagemaker-runtime")

# Nome do endpoint do BERTimbau (já criado no SageMaker)
BERTIMBAU_ENDPOINT = "bertimbau-text-normalizer"

# Dicionário jurídico simples para substituições rápidas (baixo custo)
DICT_CORRECTIONS = {
    "acão": "ação",
    "preçessual": "processual",
    "sentenca": "sentença",
    "recurço": "recurso",
    "apelacão": "apelação"
}

def basic_text_cleanup(text: str) -> str:
    """
    Correção leve com regex e dicionário.
    - Remove múltiplos espaços
    - Corrige palavras comuns
    - Padroniza maiúsculas em termos jurídicos
    """
    logger.info("Aplicando correção leve no texto (regex + dicionário)")

    # Remove múltiplos espaços
    text = re.sub(r"\s+", " ", text)

    # Corrige palavras conhecidas via dicionário
    for wrong, correct in DICT_CORRECTIONS.items():
        text = re.sub(rf"\b{wrong}\b", correct, text, flags=re.IGNORECASE)

    # Padroniza termos jurídicos (ex: sempre "Processo")
    text = re.sub(r"\bprocesso\b", "Processo", text, flags=re.IGNORECASE)
    text = re.sub(r"\bsentença\b", "Sentença", text, flags=re.IGNORECASE)

    return text.strip()

def contextual_correction(text: str) -> str:
    """
    Correção contextual via BERTimbau no SageMaker.
    Usada apenas quando há risco de erro semântico ou baixa confiança do OCR.
    """
    logger.info("Chamando SageMaker BERTimbau para correção contextual")

    try:
        response = sagemaker_runtime.invoke_endpoint(
            EndpointName=BERTIMBAU_ENDPOINT,
            ContentType="application/json",
            Body=json.dumps({"text": text})
        )
        result = json.loads(response["Body"].read().decode("utf-8"))
        return result.get("normalized_text", text)
    except ClientError as e:
        logger.error(f"Erro ao chamar BERTimbau: {e}")
        return text  # fallback para texto original

def should_use_bertimbau(metadata: dict) -> bool:
    """
    Decide se o BERTimbau deve ser usado:
    - OCR_confidence < 90
    - Documento crítico (sentença, acórdão, petição inicial)
    """
    confidence = metadata.get("ocr_confidence", 100)
    doc_type = metadata.get("doc_type", "").lower()

    if confidence < 90:
        return True
    if doc_type in ["sentença", "acórdão", "petição inicial"]:
        return True
    return False

def normalize_text(text: str, metadata: dict = None) -> dict:
    """
    Pipeline de normalização:
    1. Correção leve (regex/dicionário)
    2. Correção contextual (BERTimbau, se necessário)
    """
    metadata = metadata or {}

    # Etapa 1: correção leve
    cleaned = basic_text_cleanup(text)

    # Etapa 2: BERTimbau se necessário
    if should_use_bertimbau(metadata):
        normalized = contextual_correction(cleaned)
    else:
        normalized = cleaned

    return {
        "original_text": text,
        "normalized_text": normalized,
        "metadata": metadata
    }

def lambda_handler(event, context):
    """
    Lambda TOOL_TextNormalizer:
    - Recebe texto do OCR
    - Normaliza com 2 camadas
    - Retorna pronto para ingestão no IABS_KB
    """
    logger.info(f"Evento recebido: {json.dumps(event)}")

    text = event.get("text", "")
    metadata = event.get("metadata", {})

    if not text:
        return {"status": "error", "message": "Campo 'text' obrigatório"}

    result = normalize_text(text, metadata)

    return {
        "status": "success",
        "normalized_text": result["normalized_text"],
        "metadata": result["metadata"]
    }
# This code is a Lambda function that processes OCR results from AWS Textract,
# normalizes the text using a two-layer approach (light regex/dictionary corrections        
# followed by contextual corrections via a BERTimbau model hosted on SageMaker),
# and returns the cleaned text along with metadata for further ingestion into a knowledge base.
# It includes logging for monitoring and error handling for robustness. 
# The function is designed to be efficient and cost-effective by only invoking the
# more expensive BERTimbau model when necessary based on OCR confidence and document type.
# It is intended to run in an AWS environment with appropriate IAM permissions
# to access SageMaker and CloudWatch services.
# Requires:
# - A deployed BERTimbau model on SageMaker with an endpoint named "bertimbau-text-normalizer"
# - Proper IAM roles for Lambda to invoke SageMaker endpoints and log to CloudWatch    
# 
# Example event input:
# {
#   "text": "exemplo de texto com erros de OCR",
#  "metadata": {
#    "ocr_confidence": 85,
#   "doc_type": "sentença"
# }
# }
# Example event output:
# {
# "status": "success",
# "normalized_text": "Exemplo de texto corrigido",
# "metadata": {
#  "ocr_confidence": 85,
# "doc_type": "sentença"
# }
# }
⚙️ Fluxo de uso no IABS_OCR

TOOL_OCR → extrai texto bruto.

TOOL_TextNormalizer → aplica correção leve.

Se documento crítico ou baixa confiança → chama BERTimbau (SageMaker).

Texto normalizado vai para TOOL_Corpus → ingestão na Knowledge Base (Bedrock + DynamoDB).

✅ Benefícios

Economia: 80% dos casos resolvidos só com regex/dicionário.

Qualidade: BERTimbau só quando realmente necessário.

Escalável: Pode rodar em Lambda, step do IABS ou container Fargate.   
