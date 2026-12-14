"""Silver: aerolíneas limpias, una fila por aerolínea.

Origen: bronze.airlines.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from flights.common.quality import Check, basic_checks

COMMENT = "Aerolíneas limpias: código IATA en mayúsculas y sin espacios, una fila por aerolínea. Origen: bronze.airlines."


def build_silver_airlines(bronze: DataFrame) -> DataFrame:
    """Normaliza código y nombre, y conserva la trazabilidad de Bronze."""
    return bronze.select(
        F.upper(F.trim(F.col("IATA_CODE"))).alias("airline_code"),
        F.trim(F.col("AIRLINE")).alias("airline_name"),
        "_source_file",
        "_ingested_at",
        "_batch_id",
    )


def airlines_checks(silver: DataFrame, bronze: DataFrame) -> list[Check]:
    checks = basic_checks(silver, key=["airline_code"], required=["airline_code", "airline_name"])
    checks.append(
        Check("filas_iguales_a_bronze", "Filas en Silver menos filas en Bronze", silver.count() - bronze.count())
    )
    return checks
