import boto3
from PIL import Image
from PIL.ExifTags import TAGS, GPSTAGS

def extract_gps(image_path):
    """Extrai coordenadas GPS de uma imagem usando Pillow"""
    image = Image.open(image_path)
    exif = image._getexif()
    gps_data = {}
    if exif:
        for tag, value in exif.items():
            tag_name = TAGS.get(tag, tag)
            if tag_name == "GPSInfo":
                for gps_tag in value:
                    gps_tag_name = GPSTAGS.get(gps_tag, gps_tag)
                    gps_data[gps_tag_name] = value[gps_tag]
    return gps_data

def lambda_handler(event, context):
    s3 = boto3.client("s3")
    bucket = event["Records"][0]["s3"]["bucket"]["name"]
    key = event["Records"][0]["s3"]["object"]["key"]
    
    # Download da imagem do S3
    local_path = f"/tmp/{key}"
    s3.download_file(bucket, key, local_path)
    
    # Extrair GPS
    gps_info = extract_gps(local_path)
    # Converter para formato decimal (ex: função auxiliar)
    coordinates = convert_to_decimal(gps_info)
    
    # Salvar em DynamoDB ou outro serviço
    dynamodb = boto3.resource("dynamodb")
    table = dynamodb.Table("GPSData")
    table.put_item(Item={"image_key": key, "coordinates": coordinates})
    
    return {"statusCode": 200, "body": f"GPS data extracted for {key}"}