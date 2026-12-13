"""Dimensión aerolínea del modelo estrella (Gold A).

Grano: una fila por aerolínea. Clave: airline_code (código IATA).
Origen: silver.airlines.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

COLUMNS = ["airline_code", "airline_name"]

# Estructura de la tabla. Se crea una sola vez (IF NOT EXISTS) y después solo
# se reemplazan los datos, así la clave y los comentarios no se pierden.
DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  airline_code STRING NOT NULL COMMENT 'Código IATA de la aerolínea. Clave primaria.',
  airline_name STRING NOT NULL COMMENT 'Nombre de la aerolínea.',
  CONSTRAINT pk_dim_airline PRIMARY KEY (airline_code)
)
COMMENT 'Dimensión aerolínea: una fila por aerolínea. Origen: silver.airlines.'
"""


def build_dim_airline(airlines: DataFrame) -> DataFrame:
    """Arma la dimensión a partir de silver.airlines."""
    return airlines.select(*COLUMNS)


def check_dim_airline(dim: DataFrame) -> None:
    """Corta la ejecución si la dimensión no cumple las reglas de la clave."""
    stats = dim.agg(
        F.count("*").alias("filas"),
        F.countDistinct("airline_code").alias("codigos_unicos"),
        F.count(F.when(F.col("airline_code").isNull(), 1)).alias("codigos_nulos"),
        F.count(F.when(F.col("airline_name").isNull(), 1)).alias("nombres_nulos"),
    ).first()

    if stats.filas == 0:
        raise ValueError("dim_airline está vacía")
    if stats.codigos_nulos > 0:
        raise ValueError(f"dim_airline tiene {stats.codigos_nulos} códigos nulos")
    if stats.nombres_nulos > 0:
        raise ValueError(f"dim_airline tiene {stats.nombres_nulos} nombres nulos")
    if stats.codigos_unicos != stats.filas:
        raise ValueError("dim_airline tiene códigos de aerolínea duplicados")
