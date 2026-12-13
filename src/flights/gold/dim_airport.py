"""Dimensión aeropuerto del modelo estrella (Gold A).

Grano: una fila por aeropuerto. Clave: airport_code (código IATA).
La tabla de hechos la usa dos veces: como aeropuerto de origen y de destino.
Origen: silver.airports (datos) y silver.weather (qué aeropuertos tienen clima).
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from flights.common.quality import check_table

DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  airport_code STRING NOT NULL COMMENT 'Código IATA del aeropuerto. Clave primaria.',
  airport_name STRING NOT NULL COMMENT 'Nombre del aeropuerto.',
  city STRING COMMENT 'Ciudad.',
  state STRING COMMENT 'Estado de EE.UU. (sigla).',
  country STRING COMMENT 'País.',
  latitude DOUBLE NOT NULL COMMENT 'Latitud en grados decimales.',
  longitude DOUBLE NOT NULL COMMENT 'Longitud en grados decimales.',
  coordinates_corrected BOOLEAN NOT NULL COMMENT 'True si las coordenadas faltaban en la fuente y se completaron a mano en Silver.',
  has_weather BOOLEAN NOT NULL COMMENT 'True si el aeropuerto tiene clima horario (está entre los 50 de origen con más vuelos).',
  CONSTRAINT pk_dim_airport PRIMARY KEY (airport_code)
)
COMMENT 'Dimensión aeropuerto: una fila por aeropuerto. fact_flights la usa como origen y como destino. Origen: silver.airports y silver.weather.'
"""


def build_dim_airport(airports: DataFrame, weather: DataFrame) -> DataFrame:
    """Arma la dimensión a partir de silver.airports y marca los aeropuertos
    que tienen datos de clima en silver.weather."""
    with_weather = (
        weather.select("airport_code").distinct().withColumn("has_weather", F.lit(True))
    )

    return airports.join(with_weather, "airport_code", "left").select(
        "airport_code",
        "airport_name",
        "city",
        "state",
        "country",
        "latitude",
        "longitude",
        F.coalesce("coordinates_corrected", F.lit(False)).alias("coordinates_corrected"),
        F.coalesce("has_weather", F.lit(False)).alias("has_weather"),
    )


def check_dim_airport(dim: DataFrame, weather: DataFrame) -> None:
    """Corta la ejecución si la dimensión no cumple las reglas de la clave o si
    algún aeropuerto con clima no quedó en la dimensión."""
    check_table(
        dim,
        "dim_airport",
        key=["airport_code"],
        required=["airport_code", "airport_name", "latitude", "longitude"],
    )

    esperados = weather.select("airport_code").distinct().count()
    marcados = dim.filter(F.col("has_weather")).count()
    if marcados != esperados:
        raise ValueError(
            f"dim_airport marca {marcados} aeropuertos con clima, pero silver.weather tiene {esperados}"
        )
