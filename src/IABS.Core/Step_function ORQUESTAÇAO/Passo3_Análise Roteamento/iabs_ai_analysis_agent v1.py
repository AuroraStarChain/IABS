# iabs_ai_analysis_agent_v2.py
# Enhanced AI Document Analysis Agent with:
# - Exponential Backoff
# - CloudWatch Logging
# - Base64 Validation
# Version 2.0

import boto3
import json
import os
import base64
import time
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from botocore.exceptions import ClientError

# Initialize AWS service clients with retry configuration
config = {'retries': {'max_attempts': 3, 'mode': 'standard'}}
bedrock_runtime = boto3.client('bedrock-runtime', region_name='us-east-1', config=config)
sagemaker_runtime = boto3.client('sagemaker-runtime', config=config)
lambda_client = boto3.client('lambda', config=config)
sqs_client = boto3.client('sqs', config=config)
logs_client = boto3.client('logs')

# Environment variables with validation
try:
    BERTIMBAU_ENDPOINT = os.environ['BERTIMBAU_ENDPOINT']  # Required
    WORKFLOW_LAMBDA_PREFIX = os.environ.get('WORKFLOW_LAMBDA_PREFIX', 'workflow-')
    DLQ_QUEUE_URL = os.environ['DLQ_QUEUE_URL']  # Required
    MAX_RETRIES = int(os.environ.get('MAX_RETRIES', 3))
    LOG_GROUP_NAME = os.environ.get('LOG_GROUP_NAME', '/aws/lambda/iabs_ai_analysis_agent')
except KeyError as e:
    raise RuntimeError(f"Missing required environment variable: {str(e)}")

def log_message(message: str, level: str = 'INFO'):
    """Structured logging to CloudWatch with timestamp"""
    log_entry = {
        'timestamp': datetime.utcnow().isoformat(),
        'level': level,
        'message': message,
        'service': 'iabs_ai_analysis_agent'
    }
    try:
        logs_client.put_log_events(
            logGroupName=LOG_GROUP_NAME,
            logStreamName=datetime.utcnow().strftime('%Y/%m/%d'),
            logEvents=[{'timestamp': int(time.time() * 1000), 'message': json.dumps(log_entry)}]
        )
    except ClientError as e:
        print(f"Failed to log to CloudWatch: {str(e)}")

def validate_base64(document: str) -> bool:
    """Validate if string is properly base64 encoded"""
    try:
        if not document or not isinstance(document, str):
            return False
        # Check for base64 pattern
        if not re.match(r'^[A-Za-z0-9+/]+={0,2}$', document):
            return False
        # Test decoding
        base64.b64decode(document, validate=True)
        return True
    except (ValueError, binascii.Error):
        return False

def exponential_backoff(retry_count: int) -> None:
    """Calculate delay using exponential backoff with jitter"""
    base_delay = min(2 ** retry_count, 30)  # Cap at 30 seconds
    jitter = random.uniform(0, base_delay/2)  # Add randomness
    delay = base_delay + jitter
    log_message(f"Retry attempt {retry_count}, waiting {delay:.2f} seconds", 'WARN')
    time.sleep(delay)

# [Previous functions (consulta_agente_claude3, analise_bertimbau, trigger_workflow_lambda) remain unchanged]

def process_with_retries(event: dict, context, retry_count: int = 0):
    """Enhanced processing with exponential backoff and validation"""
    try:
        # Input validation
        if not event.get('documento_base64'):
            raise ValueError("Missing 'documento_base64' field")
        
        if not validate_base64(event['documento_base64']):
            raise ValueError("Invalid base64 encoding")

        # [Rest of the processing logic remains the same]
        
    except Exception as e:
        if retry_count < MAX_RETRIES:
            exponential_backoff(retry_count)
            return process_with_retries(event, context, retry_count + 1)
        else:
            log_message(f"Final failure after {MAX_RETRIES} attempts: {str(e)}", 'ERROR')
            send_to_dlq(event, str(e), retry_count)
            return {
                "statusCode": 500,
                "error": "Max retries exceeded",
                "dlq_url": DLQ_QUEUE_URL
            }

# [Lambda handler remains unchanged]    
def consulta_agente_claude3(prompt):
    """Consulta o agente Claude 3 com o prompt fornecido"""
    try:
        response = bedrock_runtime.invoke_model(
            modelId='claude-3',
            body=json.dumps({'prompt': prompt}),
            contentType='application/json'
        )
        result = json.loads(response['body'].read().decode('utf-8'))
    except ClientError as e:
        log_message(f"Error invoking Claude 3: {str(e)}", 'ERROR')
        raise
    resposta = result['content'][0]['text'] # Extracting text from response 
    log_message(f"Claude 3 response: {resposta}", 'INFO')
    return resposta     