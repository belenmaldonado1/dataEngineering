"""Bronze: clima horario de Open-Meteo (reanálisis ERA5) para los aeropuertos
de origen con más vuelos. Se guardan las respuestas JSON sin modificar."""

import time
from datetime import date
from typing import Callable

import requests
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from flights.common.ingestion import add_ingestion_columns

URL = "https://archive-api.open-meteo.com/v1/archive"

HOURLY_VARS = [
    "temperature_2m", "precipitation", "snowfall",
    "wind_speed_10m", "wind_gusts_10m", "cloud_cover",
]

# Límite gratuito de Open-Meteo: 10.000 "llamadas" por día. Una llamada pesa
# más si pide más de 14 días o más de 10 variables.
DAILY_LIMIT = 10_000

DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  airport_iata STRING COMMENT 'Código IATA del aeropuerto consultado.',
  request_url STRING COMMENT 'URL llamada, con sus parámetros.',
  raw_json STRING COMMENT 'Respuesta de la API sin modificar.',
  source_file STRING COMMENT 'Copia del JSON guardada en el volume openmeteo.',
  start_date STRING COMMENT 'Inicio del rango pedido.',
  end_date STRING COMMENT 'Fin del rango pedido.',
  _ingested_at TIMESTAMP COMMENT 'Momento de la carga.',
  _batch_id STRING COMMENT 'Identificador de la corrida.'
)
COMMENT 'Clima horario de Open-Meteo (ERA5) sin transformar: una fila por aeropuerto y rango pedido.'
"""

# Re-ejecutable: el mismo aeropuerto y rango se reemplaza, no se duplica.
MERGE = """
MERGE INTO {table} t
USING {source} s
ON t.airport_iata = s.airport_iata AND t.start_date = s.start_date AND t.end_date = s.end_date
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""

ERRORS_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  source STRING COMMENT 'API que falló.',
  item STRING COMMENT 'Qué se estaba pidiendo (por ejemplo, el aeropuerto).',
  error STRING COMMENT 'Mensaje de error.',
  _ingested_at TIMESTAMP COMMENT 'Momento de la carga.',
  _batch_id STRING COMMENT 'Identificador de la corrida.'
)
COMMENT 'Errores de ingesta de APIs externas: qué falló, cuándo y en qué corrida.'
"""


def top_origin_airports(flights: DataFrame, airports: DataFrame, n: int) -> DataFrame:
    """Los n aeropuertos de origen con más vuelos que tienen coordenadas.
    A igual cantidad de vuelos desempata por código, para que el resultado no cambie entre corridas."""
    return (
        flights.groupBy("ORIGIN_AIRPORT").count()
        .join(airports, F.col("ORIGIN_AIRPORT") == F.col("IATA_CODE"))
        .filter(F.col("LATITUDE").isNotNull())
        .orderBy(F.desc("count"), F.asc("IATA_CODE"))
        .limit(n)
        .select("IATA_CODE", "LATITUDE", "LONGITUDE")
    )


def estimated_weight(n_airports: int, start_date: str, end_date: str, n_vars: int = len(HOURLY_VARS)) -> float:
    """Cuántas de las 10.000 llamadas diarias consume la descarga."""
    n_days = (date.fromisoformat(end_date) - date.fromisoformat(start_date)).days + 1
    return n_airports * (n_days / 14) * (n_vars / 10)


def request_params(latitude, longitude, start_date: str, end_date: str) -> dict:
    """Parámetros de la consulta. timezone=auto devuelve las horas en hora local del aeropuerto."""
    return {
        "latitude": latitude,
        "longitude": longitude,
        "start_date": start_date,
        "end_date": end_date,
        "hourly": ",".join(HOURLY_VARS),
        "timezone": "auto",
    }


def fetch_with_retries(
    params: dict,
    get: Callable = requests.get,
    sleep: Callable = time.sleep,
    retries: int = 5,
):
    """Llama a la API. Si responde 429 (demasiadas llamadas) o un error del
    servidor (5xx), espera 5, 10, 20, 40 y 80 segundos antes de reintentar.
    `get` y `sleep` se reemplazan en las pruebas."""
    response = None
    for attempt in range(retries):
        response = get(URL, params=params, timeout=60)
        if response.status_code == 429 or response.status_code >= 500:
            sleep(5 * 2 ** attempt)
            continue
        response.raise_for_status()
        return response
    response.raise_for_status()
    raise RuntimeError(f"Open-Meteo no respondió después de {retries} intentos")


def weather_dataframe(
    spark: SparkSession,
    rows: list[tuple[str, str, str, str]],
    start_date: str,
    end_date: str,
    batch_id: str,
    ingested_at,
) -> DataFrame:
    df = spark.createDataFrame(
        rows, "airport_iata string, request_url string, raw_json string, source_file string"
    )
    df = df.withColumn("start_date", F.lit(start_date)).withColumn("end_date", F.lit(end_date))
    return add_ingestion_columns(df, batch_id, ingested_at)


def errors_dataframe(spark: SparkSession, errors: list[tuple[str, str]], batch_id: str, ingested_at) -> DataFrame:
    df = spark.createDataFrame(errors, "item string, error string").select(
        F.lit("open-meteo").alias("source"), "item", "error"
    )
    return add_ingestion_columns(df, batch_id, ingested_at)
