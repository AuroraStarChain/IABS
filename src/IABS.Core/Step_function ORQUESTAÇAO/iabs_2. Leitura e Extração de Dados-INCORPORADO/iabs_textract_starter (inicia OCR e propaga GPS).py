import boto3
import json

textract = boto3.client('textract')

def lambda_handler(event, context):
    bucket = event['bucket']
    document_key = event['document_key']
    gps = event.get('gps', {})  # latitude/longitude

    try:
        response = textract.start_document_text_detection(
            DocumentLocation={'S3Object': {'Bucket': bucket, 'Name': document_key}}
        )

        job_id = response['JobId']

        return {
            'statusCode': 200,
            'job_id': job_id,
            'document_key': document_key,
            'gps': gps
        }

    except Exception as e:
        return {
            'statusCode': 500,
            'error': str(e)
        }
