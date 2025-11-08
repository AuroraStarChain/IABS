import boto3
import json
from datetime import datetime

textract = boto3.client('textract')
dynamodb = boto3.resource('dynamodb')
table = dynamodb.Table('iabs_ocr_results')

def lambda_handler(event, context):
    job_id = event.get('job_id')
    document_key = event.get('document_key', 'unknown')
    gps = event.get('gps', {})

    if not job_id:
        return {'statusCode': 400, 'body': 'JobId não fornecido'}

    try:
        response = textract.get_document_text_detection(JobId=job_id)
        status = response['JobStatus']

        if status != 'SUCCEEDED':
            return {
                'statusCode': 202,
                'body': f"OCR em andamento. Status: {status}"
            }

        all_text = []
        next_token = None

        while True:
            if next_token:
                response = textract.get_document_text_detection(JobId=job_id, NextToken=next_token)
            else:
                response = textract.get_document_text_detection(JobId=job_id)

            for block in response.get('Blocks', []):
                if block['BlockType'] == 'LINE':
                    all_text.append(block['Text'])

            next_token = response.get('NextToken')
            if not next_token:
                break

        extracted_text = "\n".join(all_text)

        table.put_item(
            Item={
                'job_id': job_id,
                'document_key': document_key,
                'ocr_text': extracted_text,
                'gps': gps,
                'timestamp': datetime.utcnow().isoformat()
            }
        )

        return {
            'statusCode': 200,
            'body': json.dumps({'message': 'Texto OCR armazenado com GPS', 'job_id': job_id})
        }

    except Exception as e:
        return {
            'statusCode': 500,
            'body': json.dumps({'error': str(e)})
        }
# This code is a Lambda function that processes OCR results from AWS Textract,
# stores the extracted text in DynamoDB, and associates it with GPS data.   