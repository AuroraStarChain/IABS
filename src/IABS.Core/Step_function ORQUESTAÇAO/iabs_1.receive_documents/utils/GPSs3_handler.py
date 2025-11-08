import boto3
import requests
from PIL import Image
from PIL.ExifTags import TAGS, GPSTAGS
import logging
import os
from io import BytesIO

# Configuração de logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Cliente S3
s3 = boto3.client('s3')

def save_file_to_s3(bucket, key, content, metadata=None):
    """
    Salva arquivo no S3 com metadados opcionais
    
    Args:
        bucket (str): Nome do bucket S3
        key (str): Chave do objeto no S3
        content (bytes): Conteúdo do arquivo
        metadata (dict, optional): Metadados adicionais
    
    Returns:
        str: Chave do objeto salvo
    """
    try:
        extra_args = {}
        if metadata:
            extra_args['Metadata'] = metadata
            
        s3.put_object(
            Bucket=bucket, 
            Key=key, 
            Body=content,
            **extra_args
        )
        logger.info(f"Arquivo salvo no S3: {key}")
        return key
    except Exception as e:
        logger.error(f"Erro ao salvar arquivo no S3: {str(e)}")
        raise

def get_file_from_s3(bucket, key):
    """
    Recupera arquivo do S3
    
    Args:
        bucket (str): Nome do bucket S3
        key (str): Chave do objeto no S3
    
    Returns:
        tuple: (conteúdo do arquivo, nome do arquivo)
    """
    try:
        response = s3.get_object(Bucket=bucket, Key=key)
        content = response['Body'].read()
        filename = os.path.basename(key)
        logger.info(f"Arquivo recuperado do S3: {key}")
        return content, filename
    except Exception as e:
        logger.error(f"Erro ao recuperar arquivo do S3: {str(e)}")
        raise

def download_from_url(url):
    """
    Download de arquivo a partir de URL
    
    Args:
        url (str): URL do arquivo
    
    Returns:
        bytes: Conteúdo do arquivo
    """
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        logger.info(f"Download realizado da URL: {url}")
        return response.content
    except Exception as e:
        logger.error(f"Erro ao fazer download da URL {url}: {str(e)}")
        raise

def extract_gps_metadata(file_content, filename):
    """
    Extrai metadados GPS de arquivos de imagem
    
    Args:
        file_content (bytes): Conteúdo do arquivo
        filename (str): Nome do arquivo para identificar extensão
    
    Returns:
        dict: Metadados GPS extraídos ou dicionário vazio se não encontrado
    """
    try:
        # Verifica se é uma imagem suportada
        supported_extensions = ['.jpg', '.jpeg', '.tiff', '.tif', '.png']
        file_ext = os.path.splitext(filename.lower())[1]
        
        if file_ext not in supported_extensions:
            logger.info(f"Arquivo {filename} não é uma imagem suportada para extração GPS")
            return {}
        
        # Abre a imagem a partir do conteúdo em memória
        image = Image.open(BytesIO(file_content))
        
        # Obtém metadados EXIF
        exif_data = image._getexif()
        
        if not exif_data:
            logger.info(f"Nenhum dado EXIF encontrado em {filename}")
            return {}
        
        gps_data = {}
        
        # Procura por informações GPS nos metadados EXIF
        for tag_id, value in exif_data.items():
            tag_name = TAGS.get(tag_id, tag_id)
            
            if tag_name == "GPSInfo":
                # Processa informações GPS
                for gps_tag_id in value:
                    gps_tag_name = GPSTAGS.get(gps_tag_id, gps_tag_id)
                    gps_data[gps_tag_name] = value[gps_tag_id]
        
        if not gps_data:
            logger.info(f"Nenhum dado GPS encontrado em {filename}")
            return {}
        
        # Converte coordenadas GPS para formato decimal se disponível
        decimal_coords = convert_gps_to_decimal(gps_data)
        if decimal_coords:
            gps_data['decimal_coordinates'] = decimal_coords
        
        logger.info(f"Metadados GPS extraídos de {filename}: {len(gps_data)} elementos")
        return gps_data
        
    except Exception as e:
        logger.warning(f"Erro ao extrair metadados GPS de {filename}: {str(e)}")
        return {}

def convert_gps_to_decimal(gps_data):
    """
    Converte coordenadas GPS do formato EXIF para decimal
    
    Args:
        gps_data (dict): Dados GPS brutos do EXIF
    
    Returns:
        dict: Coordenadas em formato decimal ou None se não possível converter
    """
    try:
        # Extrai latitude
        lat_ref = gps_data.get('GPSLatitudeRef', 'N')
        lat_data = gps_data.get('GPSLatitude')
        
        # Extrai longitude
        lon_ref = gps_data.get('GPSLongitudeRef', 'E')
        lon_data = gps_data.get('GPSLongitude')
        
        if not lat_data or not lon_data:
            return None
        
        # Converte latitude para decimal
        lat_decimal = convert_dms_to_decimal(lat_data, lat_ref)
        
        # Converte longitude para decimal
        lon_decimal = convert_dms_to_decimal(lon_data, lon_ref)
        
        return {
            'latitude': lat_decimal,
            'longitude': lon_decimal,
            'latitude_ref': lat_ref,
            'longitude_ref': lon_ref
        }
        
    except Exception as e:
        logger.warning(f"Erro ao converter coordenadas GPS: {str(e)}")
        return None

def convert_dms_to_decimal(dms, ref):
    """
    Converte graus, minutos, segundos para decimal
    
    Args:
        dms (tuple): Tupla (graus, minutos, segundos)
        ref (str): Referência (N/S para latitude, E/W para longitude)
    
    Returns:
        float: Coordenada em formato decimal
    """
    try:
        # Converte frações para números decimais
        degrees = float(dms[0].numerator) / float(dms[0].denominator) if hasattr(dms[0], 'numerator') else float(dms[0])
        minutes = float(dms[1].numerator) / float(dms[1].denominator) if hasattr(dms[1], 'numerator') else float(dms[1])
        seconds = float(dms[2].numerator) / float(dms[2].denominator) if hasattr(dms[2], 'numerator') else float(dms[2])
        
        # Calcula decimal
        decimal = degrees + (minutes / 60.0) + (seconds / 3600.0)
        
        # Ajusta sinal baseado na referência
        if ref in ['S', 'W']:
            decimal = -decimal
            
        return round(decimal, 6)
        
    except Exception as e:
        logger.warning(f"Erro na conversão DMS para decimal: {str(e)}")
        raise

# Exemplo de uso integrado
if __name__ == "__main__":
    # Exemplo de teste da extração GPS
    test_url = "https://example.com/image-with-gps.jpg"
    
    try:
        # Download da imagem
        image_content = download_from_url(test_url)
        
        # Extrai metadados GPS
        gps_metadata = extract_gps_metadata(image_content, "test_image.jpg")
        
        print("Metadados GPS extraídos:", gps_metadata)
        
        # Salva no S3 com metadados
        if gps_metadata:
            save_file_to_s3(
                bucket="my-bucket",
                key="images/test_image.jpg",
                content=image_content,
                metadata={
                    "gps_data": str(gps_metadata.get('decimal_coordinates', {}))
                }
            )
            
    except Exception as e:
        print(f"Erro no processamento: {e}")
