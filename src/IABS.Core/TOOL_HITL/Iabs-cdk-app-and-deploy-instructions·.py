# app.py - CDK entrypoint for IABS Stack
from aws_cdk import App
from iabs_stack import IabsStack

app = App()
IabsStack(app, "IabsStack")
app.synth()

# requirements.txt
# aws-cdk-lib==2.*
# constructs>=10.0.0
# boto3

# README - Deploy instructions
"""
1) Pré-requisitos
   - Node.js (mínimo 16 LTS) e AWS CDK v2 (npm install -g aws-cdk)
   - Python 3.10 ou 3.11
   - AWS CLI configurado (aws configure) com credenciais que tenham permissão para criar recursos

2) Criar ambiente Python
   python -m venv .env
   source .env/bin/activate   # Linux / macOS
   .\.env\Scripts\activate    # Windows

3) Instalar dependências
   pip install -r requirements.txt

4) Bootstrap CDK (se ainda não tiver feito na conta/região)
   cdk bootstrap aws://<ACCOUNT_ID>/<REGION>

5) Sintetizar (opcional)
   cdk synth

6) Deploy
   cdk deploy --all

7) Após deploy
   - Pegue os outputs (bucket name, table names, state machine ARN, flow definition name)
   - Atualize variáveis de ambiente no serviço FastAPI (S3_BUCKET, DDB_* etc.)

8) Observações
   - Ajuste nomes (bucket) para serem únicos na conta globalmente.
   - Configure KMS para criptografia at-rest quando for produzir.

"""
# iabs_stack.py - Definição da stack CDK para IABS
from aws_cdk import (       

    Stack,
    aws_s3 as s3,               
    aws_dynamodb as ddb,         
    aws_iam as iam,  # Importação corrigida
    aws_stepfunctions as sfn,
    aws_stepfunctions_tasks as tasks,
    aws_ssm as ssm,
    Duration,
    CfnOutput               
)
from constructs import Construct        
import os   
import boto3
import json
from botocore.exceptions import ClientError
from datetime import datetime
import uuid
import logging
import re
import time
from aws_cdk.aws_lambda import Runtime, Code, Function, LayerVersion
from aws_cdk.aws_lambda_python_alpha import PythonFunction, PythonLayerVersion
from aws_cdk.aws_lambda_event_sources import S3EventSource
from aws_cdk.aws_apigateway import LambdaRestApi, Cors
from aws_cdk.aws_logs import RetentionDays
from aws_cdk.aws_sns import Topic
from aws_cdk.aws_sns_subscriptions import EmailSubscription
from aws_cdk.aws_sqs import Queue
from aws_cdk.aws_sqs_subscriptions import SqsSubscription
from aws_cdk.aws_events import Rule, Schedule
from aws_cdk.aws_events_targets import SfnStateMachine
from aws_cdk.aws_kms import Key, KeyProps, Alias, AliasProps, IKey
from aws_cdk.aws_cloudwatch import Alarm, ComparisonOperator, Metric, TreatMissingData
from aws_cdk.aws_cloudwatch_actions import SnsAction    
from aws_cdk.aws_apigatewayv2 import HttpApi, CorsPreflightOptions, HttpMethod
from aws_cdk.aws_apigatewayv2_integrations import HttpLambdaIntegration
from aws_cdk.aws_certificatemanager import Certificate, CertificateValidation
from aws_cdk.aws_route53 import HostedZone, ARecord, RecordTarget   
from aws_cdk.aws_route53_targets import ApiGatewayv2DomainProperties, ApiGatewayv2DomainOptions
from aws_cdk.aws_elasticloadbalancingv2 import ApplicationLoadBalancer, ApplicationProtocol, ApplicationTargetGroup, TargetType, ListenerAction
from aws_cdk.aws_elasticloadbalancingv2_targets import IpTarget as IpTarget 
from aws_cdk.aws_ec2 import Vpc, SecurityGroup, Peer, Port
from aws_cdk.aws_ecs import Cluster, FargateTaskDefinition, ContainerImage, LogDriver, FargateService, Protocol
from aws_cdk.aws_ecs_patterns import ApplicationLoadBalancedFargateService      
from aws_cdk.aws_ecr_assets import DockerImageAsset
from aws_cdk.aws_ecr import Repository, LifecycleRule
from aws_cdk.aws_elasticloadbalancingv2 import ApplicationListener, ApplicationListenerProps
from aws_cdk.aws_elasticloadbalancingv2 import ApplicationListenerCertificate, ApplicationListenerProps
from aws_cdk.aws_elasticloadbalancingv2 import ApplicationListenerRule, ApplicationListenerRuleProps
from aws_cdk.aws_elasticloadbalancingv2 import ApplicationTargetGroup, ApplicationTargetGroupProps
from aws_cdk.aws_elasticloadbalancingv2 import ApplicationLoadBalancer, ApplicationLoadBalancerProps
from aws_cdk.aws_elasticloadbalancingv2 import ApplicationProtocol, ApplicationProtocolProps                



