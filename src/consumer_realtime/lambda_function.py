"""
Consumer Realtime Lambda
-------------------------
Lê os registros do Kinesis Data Stream e dispara um alerta via SNS
(SMS/Email) quando algum limiar meteorológico é ultrapassado.

Variáveis de ambiente esperadas:
    SNS_TOPIC_ARN                 ARN do tópico SNS (obrigatória)
    PRECIPITATION_PROBABILITY     Limiar de probabilidade de chuva, em % (default: 10)
    WIND_SPEED                    Limiar de velocidade do vento, em m/s (default: 10)
    WIND_GUST                     Limiar de rajada de vento, em m/s (default: 10)
    RAIN_INTENSITY                Limiar de intensidade de chuva, em mm/h (default: 10)
"""
import base64
import json
import logging
import os

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

sns_client = boto3.client("sns")

SNS_TOPIC_ARN = os.environ["SNS_TOPIC_ARN"]  # obrigatória: falha rápido se não configurada

PRECIPITATION_PROBABILITY_THRESHOLD = int(os.environ.get("PRECIPITATION_PROBABILITY", 10))
WIND_SPEED_THRESHOLD = int(os.environ.get("WIND_SPEED", 10))
WIND_GUST_THRESHOLD = int(os.environ.get("WIND_GUST", 10))
RAIN_INTENSITY_THRESHOLD = int(os.environ.get("RAIN_INTENSITY", 10))


def exceeds_thresholds(values: dict) -> bool:
    return (
        values.get("precipitationProbability", 0) >= PRECIPITATION_PROBABILITY_THRESHOLD
        or values.get("windSpeed", 0) >= WIND_SPEED_THRESHOLD
        or values.get("windGust", 0) >= WIND_GUST_THRESHOLD
        or values.get("rainIntensity", 0) >= RAIN_INTENSITY_THRESHOLD
    )


def build_alert_message(values: dict) -> str:
    return (
        f"Probabilidade de Chuva: {values.get('precipitationProbability', 0)}%\n"
        f"Velocidade do Vento: {values.get('windSpeed', 0)} m/s\n"
        f"Rajada de Vento: {values.get('windGust', 0)} m/s\n"
        f"Intensidade da Chuva: {values.get('rainIntensity', 0)} mm/h\n"
    )


def lambda_handler(event, context):
    records = event.get("Records", [])
    if not records:
        logger.warning("Nenhum registro encontrado no evento.")
        return {"statusCode": 400, "body": json.dumps("No records found in the event")}

    alerts_sent = 0
    for record in records:
        try:
            payload = base64.b64decode(record["kinesis"]["data"]).decode("utf-8")
            data = json.loads(payload)
            values = data["data"]["values"]
        except (KeyError, ValueError, TypeError):
            logger.exception("Registro do Kinesis em formato inesperado, pulando.")
            continue

        if exceeds_thresholds(values):
            message = build_alert_message(values)
            response = sns_client.publish(
                TopicArn=SNS_TOPIC_ARN,
                Message=message,
                Subject="Alerta Meteorológico",
            )
            alerts_sent += 1
            logger.info("Alerta publicado no SNS. MessageId=%s", response.get("MessageId"))

    logger.info("Processados %d registros, %d alertas enviados.", len(records), alerts_sent)
    return {
        "statusCode": 200,
        "body": json.dumps("Processed Kinesis records and sent to SNS if thresholds exceeded"),
    }
