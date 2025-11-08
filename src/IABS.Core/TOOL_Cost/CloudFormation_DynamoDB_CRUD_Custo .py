from aws_cdk import (
    aws_dynamodb as dynamodb,
    core
)


class CostRecordsStack(core.Stack):

    def __init__(self, scope: core.Construct, id: str, **kwargs) -> None:
        super().__init__(scope, id, **kwargs)

        # Criando tabela DynamoDB CostRecords
        table = dynamodb.Table(
            self, "CostRecordsTable",
            table_name="CostRecords",
            partition_key=dynamodb.Attribute(
                name="TenantID",
                type=dynamodb.AttributeType.STRING
            ),
            sort_key=dynamodb.Attribute(
                name="RecordID",
                type=dynamodb.AttributeType.STRING
            ),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,  # On-demand
            removal_policy=core.RemovalPolicy.DESTROY,  # ⚠️ apenas para DEV/TEST
            point_in_time_recovery=True  # Ativar PITR para auditoria
        )

        # Índice Global Secundário para consultas por período
        table.add_global_secondary_index(
            index_name="PeriodIndex",
            partition_key=dynamodb.Attribute(
                name="TenantID",
                type=dynamodb.AttributeType.STRING
            ),
            sort_key=dynamodb.Attribute(
                name="Period",
                type=dynamodb.AttributeType.STRING
            ),
            projection_type=dynamodb.ProjectionType.ALL
        )

        # Exportar o nome da tabela como saída do stack
        core.CfnOutput(
            self, "CostRecordsTableName",
            value=table.table_name,
            description="Nome da tabela DynamoDB para custos institucionais"
        )
# Fim do arquivo CloudFormation_DynamoDB_CRUD_Custo.py  
# --- IGNORE ---
# Local: C:\IABS\src\IABS.Core\TOOLl_Cost_aggregator\CloudFormation_DynamoDB_CRUD_Custo.py
# Git: https://dev.azure.com/tribunais/Tribunais/_git/IABS?path=%2Fsrc%2FIABS.Core%2FTOOLl_Cost_aggregator%2FCloudFormation_DynamoDB_CRUD_Custo.py&version=GBmain
# Branch: main
# Commit: 9c3f3e3 - Data: 2024-10-09T15:20:00Z
# Autor: AuroraStarChain  