"""
Producer Lambda
----------------
Busca dados de clima em tempo real na API da Tomorrow.io
(https://docs.tomorrow.io/reference/welcome) e publica o payload bruto
no Kinesis Data Stream, para ser consumido pelos consumers realtime e batch.

Variáveis de ambiente esperadas:
    TOMORROW_API_KEY   Chave de API da Tomorrow.io (obrigatória)
    LATITUDE           Latitude do ponto de interesse (default: -29.6846)
    LONGITUDE          Longitude do ponto de interesse (default: -51.1419)
    STREAM_NAME         Nome do Kinesis Data Stream (default: "broker")
    AWS_REGION         Região AWS (o Lambda já injeta essa variável automaticamente)
"""
import json
import logging
import os

import boto3
import requests

logger = logging.getLogger()
logger.setLevel(logging.INFO)

TOMORROW_API_URL = "https://api.tomorrow.io/v4/weather/realtime"
TOMORROW_API_KEY = os.environ["TOMORROW_API_KEY"]  # obrigatória: falha rápido se não configurada

LATITUDE = os.environ.get("LATITUDE", "-29.6846")
LONGITUDE = os.environ.get("LONGITUDE", "-51.1419")
STREAM_NAME = os.environ.get("STREAM_NAME", "broker")
REQUEST_TIMEOUT_SECONDS = int(os.environ.get("REQUEST_TIMEOUT_SECONDS", "10"))

# O boto3 já detecta a região automaticamente a partir do ambiente de execução
# do Lambda (AWS_REGION), então não precisamos fixá-la no código.
kinesis_client = boto3.client("kinesis")


def fetch_weather_data() -> dict:
    """Busca os dados de clima atuais na API da Tomorrow.io."""
    params = {"location": f"{LATITUDE},{LONGITUDE}", "apikey": TOMORROW_API_KEY}
    headers = {"accept": "application/json"}

    response = requests.get(
        TOMORROW_API_URL, params=params, headers=headers, timeout=REQUEST_TIMEOUT_SECONDS
    )
    response.raise_for_status()  # levanta exceção em caso de erro HTTP (4xx/5xx)
    return response.json()


def publish_to_kinesis(weather_data: dict) -> dict:
    """Publica o payload de clima no Kinesis Data Stream."""
    return kinesis_client.put_record(
        StreamName=STREAM_NAME,
        Data=json.dumps(weather_data),
        PartitionKey="partition_key",
    )


def lambda_handler(event, context):
    try:
        weather_data = fetch_weather_data()
    except requests.RequestException:
        logger.exception("Falha ao consultar a API da Tomorrow.io")
        return {"statusCode": 502, "body": json.dumps("Erro ao consultar a API de clima")}

    try:
        kinesis_response = publish_to_kinesis(weather_data)
    except Exception:
        logger.exception("Falha ao publicar no Kinesis")
        return {"statusCode": 500, "body": json.dumps("Erro ao publicar no Kinesis")}

    logger.info(
        "Registro publicado no Kinesis. SequenceNumber=%s",
        kinesis_response.get("SequenceNumber"),
    )
    return {"statusCode": 200, "body": json.dumps("Dados enviados ao Kinesis com sucesso")}
