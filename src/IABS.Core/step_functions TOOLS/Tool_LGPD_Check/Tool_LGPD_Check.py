"""
TOOL_LGPD_Check Lambda (Python)
- Detecta PII (LGPD) em textos/documentos usando Amazon Comprehend.
- Integração com Step Functions (opcional: taskToken) para reportar sucesso/falha.
- Retries automáticos em chamadas AWS externas e envio para DLQ (SQS) em caso de falha persistente.
- Ao final (sucesso ou falha) chama ingest_tool_output(...) para registrar o resultado no Corpus IABS.

Variáveis de ambiente esperadas:
- TOOL_CORPUS_LAMBDA_NAME      -> nome da Lambda TOOL_Corpus (invocada via boto3.lambda.invoke)
- DLQ_SQS_URL                  -> URL da fila SQS de DLQ para erros persistentes
- MAX_RETRIES                  -> (opcional) número máximo de tentativas para chamadas externas (default 3)
- REGION                       -> região AWS (opcional; boto3 usa default)
- TOPIC_ARN_ERRORS (opcional)  -> ARN SNS para notificação de erro (se desejar)
"""

import os
import json
import time
import logging
import uuid
import boto3
import botocore
from botocore.exceptions import ClientError

# -------------------------------
# Configuração de logging
# -------------------------------
logger = logging.getLogger()
logger.setLevel(logging.INFO)  # INFO para produção; DEBUG para troubleshooting

# -------------------------------
# Variáveis de ambiente / configuração
# -------------------------------
TOOL_CORPUS_LAMBDA_NAME = os.getenv("TOOL_CORPUS_LAMBDA_NAME", "TOOL_Corpus")  # nome da lambda que ingere
DLQ_SQS_URL = os.getenv("DLQ_SQS_URL")  # se não definido, DLQ não será usado
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))
RETRY_BASE_SLEEP = float(os.getenv("RETRY_BASE_SLEEP", "0.8"))  # segundos para backoff exponencial
REGION = os.getenv("AWS_REGION")  # opcional; boto3 usa configuração padrão
TOPIC_ARN_ERRORS = os.getenv("TOPIC_ARN_ERRORS")  # opcional: SNS notificação

# -------------------------------
# Clientes AWS
# -------------------------------
# boto3 utiliza configuração de credenciais e região do ambiente Lambda automaticamente
comprehend = boto3.client("comprehend", region_name=REGION)       # para detectar PII
lambda_client = boto3.client("lambda", region_name=REGION)       # para invocar TOOL_Corpus
sqs = boto3.client("sqs", region_name=REGION)                     # para enviar DLQ
stepfunctions = boto3.client("stepfunctions", region_name=REGION) # para send_task_success/failure
sns = boto3.client("sns", region_name=REGION)                     # opcional: notificação

# -------------------------------
# Helpers: retry com backoff exponencial
# -------------------------------
def retry_with_backoff(func, max_attempts=MAX_RETRIES, base_sleep=RETRY_BASE_SLEEP, *args, **kwargs):
    """
    Tenta executar 'func' várias vezes em caso de exceção ClientError ou retriable.
    Retorna o resultado se obter sucesso, ou re-raise a última exceção.
    """
    attempt = 0
    while True:
        try:
            attempt += 1
            logger.debug(f"Retry attempt {attempt} for {func.__name__}")
            return func(*args, **kwargs)
        except ClientError as e:
            # Verifica se devemos retryar
            code = e.response.get("Error", {}).get("Code", "")
            # Alguns códigos são transitórios (ex.: Throttling, InternalError)
            retriable = code in ("ThrottlingException", "ThrottledException", "TooManyRequestsException", "InternalServerException", "ServiceUnavailable", "InternalFailure")
            logger.warning(f"ClientError at attempt {attempt} calling {func.__name__}: {code} - retriable={retriable}")
            if attempt >= max_attempts or not retriable:
                logger.error(f"Max attempts reached or non-retriable error for {func.__name__}: {e}")
                raise
            sleep = base_sleep * (2 ** (attempt - 1))
            logger.info(f"Sleeping {sleep:.2f}s before retry...")
            time.sleep(sleep)
        except Exception as e:
            # Erros não-ClientError: também fazemos retry limitado
            logger.warning(f"Erro não-ClientError at attempt {attempt} for {func.__name__}: {e}")
            if attempt >= max_attempts:
                logger.exception("Max attempts reached for non-ClientError")
                raise
            sleep = base_sleep * (2 ** (attempt - 1))
            time.sleep(sleep)

# -------------------------------
# Helper: chamada ao TOOL_Corpus (ingest_tool_output)
# - implementada como invocação síncrona (RequestResponse) da Lambda TOOL_Corpus
# -------------------------------
def ingest_tool_output(tool_name, document_id, text, metadata):
    """
    Invoca a Lambda TOOL_Corpus para inserir um documento no Corpus.
    Retorna o payload de resposta (JSON) da TOOL_Corpus.
    """
    payload = {
        "action": "ingest",
        "tool": tool_name,
        "document_id": document_id,
        "text": text,
        "metadata": metadata
    }
    logger.info(f"Ingest: invocando TOOL_Corpus {TOOL_CORPUS_LAMBDA_NAME} para document_id={document_id}")
    response = retry_with_backoff(
        lambda p: lambda_client.invoke(
            FunctionName=TOOL_CORPUS_LAMBDA_NAME,
            InvocationType="RequestResponse",  # síncrono
            Payload=json.dumps(p).encode("utf-8")
        ),
        MAX_RETRIES,
        RETRY_BASE_SLEEP,
        payload
    )
    # response['Payload'] é streaming; ler e decodificar
    resp_payload_bytes = response['Payload'].read()
    try:
        resp_payload = json.loads(resp_payload_bytes.decode('utf-8'))
    except Exception:
        # fallback: retornar string se não for JSON
        resp_payload = resp_payload_bytes.decode('utf-8')
    logger.debug(f"TOOL_Corpus response: {resp_payload}")
    return resp_payload

# -------------------------------
# Helper: enviar mensagem para DLQ (SQS)
# -------------------------------
def send_to_dlq(body: dict, reason: str = ""):
    """
    Envia um JSON para a fila DLQ (se configurada).
    Inclui metadados de erro e timestamp.
    """
    if not DLQ_SQS_URL:
        logger.warning("DLQ_SQS_URL não configurada — pulando envio para DLQ")
        return None

    payload = {
        "id": str(uuid.uuid4()),
        "timestamp": int(time.time()),
        "reason": reason,
        "body": body
    }
    logger.info(f"Enviando mensagem para DLQ ({DLQ_SQS_URL}): id={payload['id']}")
    response = retry_with_backoff(
        lambda p: sqs.send_message(QueueUrl=DLQ_SQS_URL, MessageBody=json.dumps(p)),
        MAX_RETRIES,
        RETRY_BASE_SLEEP,
        payload
    )
    logger.info(f"DLQ send_message response: {response.get('MessageId')}")
    return response

# -------------------------------
# Helper: reportar Step Functions (se taskToken fornecido)
# -------------------------------
def report_stepfunctions_success(task_token, output):
    """
    Se a execução Step Functions passou um taskToken, use send_task_success.
    """
    if not task_token:
        return
    try:
        stepfunctions.send_task_success(taskToken=task_token, output=json.dumps(output))
        logger.info("Reportado sucesso para Step Functions (send_task_success).")
    except ClientError as e:
        logger.error(f"Falha ao reportar success para StepFunctions: {e}")
        # não re-raise — StepFunctions reporting é opcional (a StepFunction pode ter seu próprio retry)
    except Exception as e:
        logger.exception("Erro inesperado ao reportar StepFunctions success.")

def report_stepfunctions_failure(task_token, error, cause):
    """
    Se a execução Step Functions passou um taskToken, use send_task_failure.
    """
    if not task_token:
        return
    try:
        stepfunctions.send_task_failure(taskToken=task_token, error=error, cause=cause)
        logger.info("Reportado failure para Step Functions (send_task_failure).")
    except ClientError as e:
        logger.error(f"Falha ao reportar failure para StepFunctions: {e}")
    except Exception as e:
        logger.exception("Erro inesperado ao reportar StepFunctions failure.")

# -------------------------------
# Função principal: execução da verificação LGPD (detect PII)
# -------------------------------
def perform_lgpd_check(text: str, language_code: str = "pt"):
    """
    Chama Amazon Comprehend para detectar entidades PII no texto.
    Retorna estrutura com findings (tipos, posições, textos detectados).
    """
    # Nota: Comprehend PII Detection suporta 'en' e 'es' em alguns endpoints;
    # para pt-BR pode ser necessário utilizar general / custom PII detector ou pipeline alternativo.
    # Aqui usamos detect_pii_entities (se disponível na região/conta)
    logger.info("Chamando Comprehend.detect_pii_entities")
    resp = retry_with_backoff(
        lambda t, lang: comprehend.detect_pii_entities(Text=t, LanguageCode=lang),
        MAX_RETRIES,
        RETRY_BASE_SLEEP,
        text,
        language_code
    )
    # Resp contém 'Entities': [ {Type, BeginOffset, EndOffset, Score}, ... ]
    entities = resp.get("Entities", [])
    logger.debug(f"Comprehend PII Entities: {entities}")
    findings = []
    for e in entities:
        # extrair trecho do texto correspondente usando offsets (se possível)
        start = e.get("BeginOffset")
        end = e.get("EndOffset")
        snippet = None
        try:
            if isinstance(start, int) and isinstance(end, int):
                snippet = text[start:end]
        except Exception:
            snippet = None
        findings.append({
            "type": e.get("Type"),
            "score": e.get("Score"),
            "begin_offset": start,
            "end_offset": end,
            "text_snippet": snippet
        })
    return {"entities": findings, "raw": resp}

# -------------------------------
# Lambda handler
# -------------------------------
def lambda_handler(event, context):
    """
    Handler da Lambda TOOL_LGPD_Check.
    Eventos esperados (exemplo):
    {
        "tool": "TOOL_LGPD_Check",
        "document_id": "lgpd_001",
        "text": "conteúdo que será verificado",
        "metadata": { ... },
        "taskToken": "optional-stepfunctions-task-token",
        "language": "pt"
    }
    """
    # 1) logs iniciais
    request_id = context.aws_request_id if context else str(uuid.uuid4())
    logger.info(f"[TOOL_LGPD_Check] start request_id={request_id}")
    logger.debug(f"Evento recebido: {json.dumps(event, ensure_ascii=False)}")

    # 2) extrair campos obrigatórios
    tool_name = event.get("tool", "TOOL_LGPD_Check")
    document_id = event.get("document_id") or f"{tool_name}_{str(uuid.uuid4())}"
    text = event.get("text")
    metadata = event.get("metadata", {})
    task_token = event.get("taskToken")  # opcional: Step Functions callback
    language = event.get("language", "pt")  # idioma do texto, default pt

    # 3) validação simples
    if not text:
        message = "Campo 'text' é obrigatório."
        logger.error(message)
        # registra falha no corpus antes de retornar (boa prática para auditoria)
        ingest_payload = {
            "tool": tool_name,
            "document_id": document_id,
            "text": f"[ERRO] {message}",
            "metadata": {**metadata, "status": "error", "error_message": message}
        }
        try:
            ingest_tool_output(
                tool_name=tool_name,
                document_id=document_id,
                text=ingest_payload["text"],
                metadata=ingest_payload["metadata"]
            )
        except Exception:
            logger.exception("Falha ao registrar erro no TOOL_Corpus (ingest_tool_output).")
        # reporta StepFunctions failure se token presente
        if task_token:
            report_stepfunctions_failure(task_token, error="BadRequest", cause=message)
        return {"status": "error", "message": message}

    # 4) execução principal com tratamento e fallback
    try:
        # 4.1) Detectar PII usando Comprehend
        logger.info(f"[TOOL_LGPD_Check] Detectando PII para document_id={document_id}")
        detect_result = perform_lgpd_check(text, language_code=language)

        # 4.2) Agrupar resultado e avaliar risco simples (exemplo heurístico)
        entities = detect_result.get("entities", [])
        risk = "baixo"
        if len(entities) >= 3:
            risk = "alto"
        elif len(entities) == 2:
            risk = "medio"

        result_payload = {
            "tool": tool_name,
            "document_id": document_id,
            "findings": entities,
            "summary": f"{len(entities)} entidades PII detectadas",
            "risk": risk,
            "metadata": metadata
        }

        logger.info(f"[TOOL_LGPD_Check] Resultado LGPD para {document_id}: risk={risk}, entities={len(entities)}")

        # 4.3) Registrar resultado no Corpus (ingest) chamando TOOL_Corpus
        ingest_text = f"TOOL_LGPD_Check result: {result_payload['summary']} - risk={risk}"
        ingest_metadata = {
            **metadata,
            "tipo": "LGPD",
            "risk": risk,
            "findings_count": len(entities)
        }

        try:
            corpus_resp = ingest_tool_output(
                tool_name=tool_name,
                document_id=document_id,
                text=ingest_text,
                metadata=ingest_metadata
            )
            logger.info(f"[TOOL_LGPD_Check] Ingest registrado no Corpus para {document_id}")
        except Exception as e:
            # se ingest falhar, enviar para DLQ e continuar retornando resultado (fail-fast para ingest)
            logger.exception("Falha ao ingerir resultado no Corpus")
            send_to_dlq(
                body={
                    "stage": "ingest_tool_output",
                    "tool": tool_name,
                    "document_id": document_id,
                    "result_payload": result_payload,
                    "error": str(e)
                },
                reason="Falha ao invocar TOOL_Corpus para ingest"
            )
            corpus_resp = {"status": "error", "message": "Falha ao registrar no corpus", "error": str(e)}

        # 4.4) Se Step Functions token informado, reportar sucesso com payload resumido
        if task_token:
            sf_output = {
                "document_id": document_id,
                "status": "LGPD_CHECK_COMPLETED",
                "risk": risk,
                "findings_count": len(entities)
            }
            try:
                report_stepfunctions_success(task_token, sf_output)
            except Exception:
                logger.exception("Não foi possível reportar success para StepFunctions (não fatal).")

        # 4.5) Retornar resultado ao chamador
        return {
            "status": "success",
            "document_id": document_id,
            "tool": tool_name,
            "risk": risk,
            "findings": entities,
            "corpus_response": corpus_resp
        }

    except Exception as e:
        # 5) Em caso de erro geral, registrar e enviar para DLQ; garantir ingest com status de erro
        logger.exception(f"[TOOL_LGPD_Check] Erro na execução para document_id={document_id}: {e}")
        error_info = {"error": str(e), "trace": True}

        # tentar registrar falha no corpus (para audit trail)
        try:
            ingest_tool_output(
                tool_name=tool_name,
                document_id=document_id,
                text=f"[ERRO] Falha na execução: {str(e)}",
                metadata={**metadata, "status": "error", "error_message": str(e)}
            )
        except Exception:
            logger.exception("Falha ao registrar erro no TOOL_Corpus")

        # enviar inteira carga para DLQ para investigação manual
        try:
            send_to_dlq(
                body={
                    "stage": "execution_error",
                    "event": event,
                    "error": str(e)
                },
                reason="Erro na execução TOOL_LGPD_Check"
            )
        except Exception:
            logger.exception("Falha ao enviar para DLQ")

        # reportar failure ao Step Functions (se houver token)
        if task_token:
            report_stepfunctions_failure(task_token, error="ExecutionError", cause=str(e))

        # retornar erro ao chamador
        return {"status": "error", "message": str(e)}

# Se desejar testar localmente, é possível adicionar um bloco __main__ com evento de exemplo.
if __name__ == "__main__":
    # Exemplo de evento para teste local
    sample_event = {
        "tool": "TOOL_LGPD_Check",
        "document_id": "lgpd_001",
        "text": "João da Silva, CPF 123.456.789-00, nasceu em 01/01/1980, residente em Rua X",
        "metadata": {"case_id": "CASE_001"},
        # "taskToken": "seu-task-token-step-functions"
    }
    print(json.dumps(lambda_handler(sample_event, None), indent=2, ensure_ascii=False))
