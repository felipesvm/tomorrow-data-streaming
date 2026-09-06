"""
Glue Job: weather_job
-----------------------
Lê as tabelas do banco "raw" no Glue Data Catalog, achata os campos
aninhados do payload da Tomorrow.io e grava o resultado em Parquet,
particionado por ano/mês/dia, na camada "gold".

Parâmetros do job (passados via --arg no Glue):
    --JOB_NAME          Nome do job (padrão exigido pelo Glue)
    --INPUT_DATABASE    Nome do banco de dados no Glue Catalog (camada raw)
    --OUTPUT_PATH       Caminho S3 de destino (camada gold), ex: s3://meu-bucket/gold/
"""
import sys

import boto3
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql.functions import col, dayofmonth, month, year

args = getResolvedOptions(sys.argv, ["JOB_NAME", "INPUT_DATABASE", "OUTPUT_PATH"])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

INPUT_DATABASE = args["INPUT_DATABASE"]
OUTPUT_PATH = args["OUTPUT_PATH"]

WEATHER_VALUE_COLUMNS = [
    "cloudBase",
    "cloudCeiling",
    "cloudCover",
    "dewPoint",
    "freezingRainIntensity",
    "humidity",
    "precipitationProbability",
    "pressureSurfaceLevel",
    "rainIntensity",
    "sleetIntensity",
    "snowIntensity",
    "temperature",
    "temperatureApparent",
    "uvHealthConcern",
    "uvIndex",
    "visibility",
    "weatherCode",
    "windDirection",
    "windGust",
    "windSpeed",
]

glue_client = boto3.client("glue")
tables = glue_client.get_tables(DatabaseName=INPUT_DATABASE)["TableList"]

for table in tables:
    table_name = table["Name"]

    datasource = glueContext.create_dynamic_frame.from_catalog(
        database=INPUT_DATABASE,
        table_name=table_name,
        transformation_ctx=f"datasource_{table_name}",
    )
    df = datasource.toDF()

    select_columns = [col("data.time").alias("time")]
    select_columns += [col(f"data.values.{c}").alias(c) for c in WEATHER_VALUE_COLUMNS]
    select_columns += [
        col("location.lat").alias("latitude"),
        col("location.lon").alias("longitude"),
    ]

    flattened_df = df.select(*select_columns)
    flattened_df = (
        flattened_df.withColumn("year", year(flattened_df["time"]))
        .withColumn("month", month(flattened_df["time"]))
        .withColumn("day", dayofmonth(flattened_df["time"]))
    )

    dynamic_frame = DynamicFrame.fromDF(flattened_df, glueContext, f"dynamic_frame_{table_name}")

    glueContext.write_dynamic_frame.from_options(
        frame=dynamic_frame,
        connection_type="s3",
        connection_options={
            "path": OUTPUT_PATH,
            "partitionKeys": ["year", "month", "day"],
        },
        format="parquet",
    )

job.commit()
