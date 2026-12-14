"""Bronze: los CSV del volume, tal como vienen, más columnas de trazabilidad.

Origen: /Volumes/<catalog>/bronze/kaggle/ (dataset de Kaggle y archivo de la BTS).
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from flights.common.ingestion import add_ingestion_columns

# Tabla Bronze -> archivo dentro del volume.
FILES = {
    "flights": "flights.csv",
    "airlines": "airlines.csv",
    "airports": "airports.csv",
    # Equivalencias de la BTS entre el ID numérico y el código IATA de cada aeropuerto.
    # Octubre de 2015 viene con códigos numéricos en vez de IATA; Silver los corrige con esto.
    "bts_airport_codes": "referencias_bts/T_ONTIME_REPORTING.csv",
}

COMMENTS = {
    "flights": "Vuelos domésticos de EE.UU. 2015 (Kaggle), tal como vienen en el CSV: todas las columnas como texto. Origen: flights.csv.",
    "airlines": "Aerolíneas (Kaggle), tal como vienen en el CSV. Origen: airlines.csv.",
    "airports": "Aeropuertos (Kaggle), tal como vienen en el CSV. Origen: airports.csv.",
    "bts_airport_codes": "Equivalencias de la BTS entre ID numérico de aeropuerto y código IATA, para corregir los vuelos de octubre. Origen: referencias_bts/T_ONTIME_REPORTING.csv.",
}


def landing_path(catalog: str) -> str:
    return f"/Volumes/{catalog}/bronze/kaggle"


def read_csv(spark: SparkSession, path: str, batch_id: str) -> DataFrame:
    """Lee un CSV sin cambiar nada (todo como texto) y agrega de qué archivo
    salió cada fila, cuándo se cargó y en qué corrida."""
    df = (
        spark.read.option("header", True)
        .csv(path)
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )
    return add_ingestion_columns(df, batch_id)
