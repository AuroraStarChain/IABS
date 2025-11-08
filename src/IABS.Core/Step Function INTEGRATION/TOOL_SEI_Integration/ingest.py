import logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)

def ingest_tool_output(tool_name, document_id, text, metadata):
    """
    Função de ingestão padrão para unificar saída dos TOOLS.
    Aqui poderíamos enviar para Kinesis, S3, OpenSearch ou outro destino.
    """
    output = {
        "tool_name": tool_name,
        "document_id": document_id,
        "text": text,
        "metadata": metadata
    }
    logger.info(f"[INGEST] {output}")
