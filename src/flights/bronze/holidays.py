"""Bronze: respuestas crudas de la API de feriados Nager.Date (EE.UU.), una fila por año."""

from typing import Callable

import requests
from pyspark.sql import DataFrame, SparkSession

from flights.common.ingestion import add_ingestion_columns

URL = "https://date.nager.at/api/v3/PublicHolidays/{year}/US"

DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  year INT COMMENT 'Año consultado.',
  request_url STRING COMMENT 'URL llamada.',
  raw_json STRING COMMENT 'Respuesta de la API sin modificar.',
  _ingested_at TIMESTAMP COMMENT 'Momento de la carga.',
  _batch_id STRING COMMENT 'Identificador de la corrida.'
)
COMMENT 'Feriados de EE.UU. de la API Nager.Date, sin transformar: una fila por año consultado.'
"""

# Re-ejecutable: si el año ya está, se reemplaza; si no, se agrega.
MERGE = """
MERGE INTO {table} t
USING {source} s ON t.year = s.year
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""


def years_between(start_date: str, end_date: str) -> list[int]:
    """Años que abarca el rango de fechas (los feriados se piden por año)."""
    return list(range(int(start_date[:4]), int(end_date[:4]) + 1))


def fetch_holidays(years: list[int], get: Callable = requests.get) -> list[tuple[int, str, str]]:
    """Llama a la API una vez por año. Si una llamada falla, corta la ejecución.
    `get` se puede reemplazar en las pruebas para no llamar a internet."""
    rows = []
    for year in years:
        url = URL.format(year=year)
        response = get(url, timeout=30)
        response.raise_for_status()
        rows.append((year, url, response.text))
    return rows


def holidays_dataframe(spark: SparkSession, rows: list[tuple[int, str, str]], batch_id: str) -> DataFrame:
    df = spark.createDataFrame(rows, "year int, request_url string, raw_json string")
    return add_ingestion_columns(df, batch_id)
