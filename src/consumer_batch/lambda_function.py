"""
Consumer Batch Lambda
-----------------------
Lê os registros do Kinesis Data Stream e grava o payload bruto no S3
(camada "raw"), particionado por ano/mês/dia, para consumo posterior
pelo Glue Crawler e pelo Glue Job.

Variáveis de ambiente esperadas:
    BUCKET_NAME    Nome do bucket S3 da camada raw (obrigatória)
"""
import base64
import json
import logging
import os
from datetime import datetime, timezone

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

s3_client = boto3.client("s3")

BUCKET_NAME = os.environ["BUCKET_NAME"]  # obrigatória: falha rápido se não configurada


def build_object_key(now: datetime) -> str:
    return (
        f"raw/year={now.year}/month={now.month:02d}/day={now.day:02d}/"
        f"weather_data_{now.isoformat()}.json"
    )


def lambda_handler(event, context):
    records = event.get("Records", [])
    saved = 0

    for record in records:
        try:
            payload = base64.b64decode(record["kinesis"]["data"])
            data = json.loads(payload)
        except (ValueError, KeyError):
            logger.exception("Registro do Kinesis em formato inesperado, pulando.")
            continue

        now = datetime.now(timezone.utc)
        object_key = build_object_key(now)

        s3_client.put_object(
            Bucket=BUCKET_NAME,
            Key=object_key,
            Body=json.dumps(data),
        )
        saved += 1
        logger.info("Objeto salvo em s3://%s/%s", BUCKET_NAME, object_key)

    logger.info("Processados %d registros, %d objetos salvos no S3.", len(records), saved)
    return {"statusCode": 200, "body": json.dumps("Dados salvos no S3 com sucesso")}
