import os
import json
import boto3
from botocore.exceptions import ClientError

# Nome do Glue Job (pode vir por ENV para facilitar uso em produção)
GLUE_JOB_NAME = os.getenv("GLUE_JOB_NAME", "SIAFI_ETL_JOB")

# Cliente Glue
glue = boto3.client("glue")

def lambda_handler(event, context):
    """
    Dispara o Glue Job com os argumentos recebidos no evento.
    Exemplo de evento (sam local invoke):
    {
      "SOURCE_S3_PATH": "s3://iabs-datalake-bruto/siafi/2024-07/*.csv",
      "DEST_S3_PATH": "s3://iabs-datalake-processado/siafi/",
      "ORGAOS_S3_PATH": "s3://iabs-refs/orgaos.csv",
      "OUTPUT_FORMAT": "parquet",
      "PARTITION_BY": "ano,mes",
      "WRITE_MODE": "append",
      "CATALOG_DB": "iabs_financas",
      "CATALOG_TABLE": "siafi_fatos"
    }
    """
    try:
        # Extrai argumentos do evento (definimos defaults coerentes)
        args = {
            "--JOB_NAME": GLUE_JOB_NAME,
            "--SOURCE_S3_PATH": event.get("SOURCE_S3_PATH"),
            "--DEST_S3_PATH": event.get("DEST_S3_PATH"),
        }

        # Opcionais
        for opt in ["ORGAOS_S3_PATH", "OUTPUT_FORMAT", "PARTITION_BY", "WRITE_MODE", "CATALOG_DB", "CATALOG_TABLE"]:
            if event.get(opt) is not None:
                args[f"--{opt}"] = str(event[opt])

        # Validação básica
        if not args["--SOURCE_S3_PATH"] or not args["--DEST_S3_PATH"]:
            return {"statusCode": 400, "body": json.dumps({"error": "SOURCE_S3_PATH e DEST_S3_PATH são obrigatórios."})}

        # Dispara o job
        response = glue.start_job_run(
            JobName=GLUE_JOB_NAME,
            Arguments=args
        )

        # Retorna o JobRunId para posterior acompanhamento (GetJobRun)
        return {
            "statusCode": 200,
            "body": json.dumps({
                "message": "Glue Job iniciado.",
                "JobName": GLUE_JOB_NAME,
                "JobRunId": response.get("JobRunId"),
                "arguments": args
            }, ensure_ascii=False)
        }

    except ClientError as e:
        return {
            "statusCode": 500,
            "body": json.dumps({"error": str(e)}, ensure_ascii=False)
        }
    except Exception as e:
        return {
            "statusCode": 500,
            "body": json.dumps({"error": f"Erro inesperado: {str(e)}"}, ensure_ascii=False)
        }       