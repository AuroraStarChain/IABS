import base64
import json
import logging
import os
import uuid
from datetime import datetime
from utils import s3_handler, gps_extractor, tenant_manager

# Configuração de logging estruturado para melhor análise em ambiente SaaS
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Constantes de ambiente - valores sensíveis devem vir de variáveis de ambiente
BUCKET_NAME = os.environ.get("DOCUMENT_BUCKET")
MAX_FILE_SIZE = int(os.environ.get("MAX_FILE_SIZE", 10485760))  # 10MB padrão

def lambda_handler(event, context):
    """
    Handler principal para processamento de documentos em ambiente multitenant.
    Processa documentos de diversas fontes, extrai metadados GPS e armazena com isolamento por tenant.
    
    Args:
        event: Dados da requisição contendo informações do documento e tenant
        context: Contexto de execução Lambda
        
    Returns:
        dict: Resposta com status e detalhes do processamento
    """
    try:
        # Identificação do tenant - essencial para ambiente multitenant
        tenant_id = event.get("tenant_id")
        if not tenant_id:
            logger.warning("Tenant ID não fornecido. Usando tenant padrão.")
            tenant_id = "default_tenant"
            
        logger.info(f"Processando documento para tenant: {tenant_id}")
        
        # Validação básica do evento
        if not event:
            logger.error("Evento vazio recebido")
            return {"statusCode": 400, "body": json.dumps({"error": "Evento vazio"})}
        
        # Determinar a origem do documento
        source = event.get("source", "api")
        logger.info(f"Origem do documento: {source}")
        
        # Processamento baseado na origem
        if source == "upload":
            # Validação de tamanho para uploads diretos
            content_length = len(event["body"])
            if content_length > MAX_FILE_SIZE:
                logger.warning(f"Arquivo muito grande: {content_length} bytes")
                return {
                    "statusCode": 413,
                    "body": json.dumps({"error": f"Arquivo excede o tamanho máximo de {MAX_FILE_SIZE} bytes"})
                }
                
            file_content = base64.b64decode(event["body"])
            filename = event["headers"].get("filename", f"document_{int(datetime.now().timestamp())}.pdf")
        
        elif source == "email":
            # Processamento de e-mail com validação de registro
            if 'Records' not in event or len(event['Records']) == 0:
                logger.error("Estrutura de e-mail inválida: nenhum record encontrado")
                return {"statusCode": 400, "body": json.dumps({"error": "Estrutura de e-mail inválida"})}
                
            record = event['Records'][0]
            if 's3' not in record or 'object' not in record['s3']:
                logger.error("Estrutura S3 inválida no record de e-mail")
                return {"statusCode": 400, "body": json.dumps({"error": "Estrutura S3 inválida"})}
                
            s3_key = record['s3']['object']['key']
            file_content, filename = s3_handler.get_file_from_s3(BUCKET_NAME, s3_key)
        
        elif source == "portal":
            # Processamento a partir de portal com validação de URL
            if "body" not in event or "file_url" not in event["body"]:
                logger.error("URL de arquivo não fornecida para origem portal")
                return {"statusCode": 400, "body": json.dumps({"error": "URL de arquivo não fornecida"})}
                
            file_url = event["body"]["file_url"]
            filename = event["body"].get("filename", f"portal_document_{int(datetime.now().timestamp())}.pdf")
            file_content = s3_handler.download_from_url(file_url)
        
        else:
            logger.error(f"Tipo de origem desconhecido: {source}")
            return {
                "statusCode": 400, 
                "body": json.dumps({"error": "Tipo de origem desconhecido"})
            }
        
        # Extrair metadados GPS do documento (se disponível)
        gps_data = {}
        try:
            gps_data = gps_extractor.extract_gps_metadata(file_content, filename)
            logger.info(f"Metadados GPS extraídos: {len(gps_data)} elementos encontrados")
        except Exception as e:
            logger.warning(f"Falha ao extrair metadados GPS: {str(e)}")
            # Não falha o processo todo, apenas registra o aviso
        
        # Gerar chave S3 com estrutura organizada por tenant e data
        file_extension = os.path.splitext(filename)[1]
        timestamp = datetime.now().strftime("%Y/%m/%d")
        unique_id = str(uuid.uuid4())[:8]
        s3_key = f"tenants/{tenant_id}/{timestamp}/{unique_id}{file_extension}"
        
        # Salvar arquivo no S3 com metadados incluindo informações GPS
        metadata = {
            "tenant_id": tenant_id,
            "source": source,
            "upload_timestamp": datetime.now().isoformat(),
            "gps_data_available": str(bool(gps_data))
        }
        
        # Adicionar dados GPS aos metadados se disponíveis
        if gps_data:
            metadata.update({"gps_data": json.dumps(gps_data)})
            
        s3_key_saved = s3_handler.save_file_to_s3(
            BUCKET_NAME, 
            s3_key, 
            file_content,
            metadata
        )
        
        # Registrar sucesso para auditoria
        logger.info(f"Documento processado com sucesso para tenant {tenant_id}. Chave S3: {s3_key_saved}")
        
        # Resposta de sucesso
        return {
            "statusCode": 200,
            "body": json.dumps({
                "message": "Arquivo recebido e armazenado com sucesso.",
                "s3_key": s3_key_saved,
                "tenant_id": tenant_id,
                "gps_data_available": bool(gps_data),
                "file_size": len(file_content)
            })
        }

    except Exception as e:
        # Log detalhado do erro para debugging em produção
        logger.error(f"Erro no processamento do documento: {str(e)}", exc_info=True)
        
        # Resposta de erro sem expor detalhes internos
        return {
            "statusCode": 500, 
            "body": json.dumps({
                "error": "Falha interna no processamento do documento",
                "request_id": context.aws_request_id if context else None
            })
        }