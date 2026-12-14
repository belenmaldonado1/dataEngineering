"""Silver: aeropuertos limpios, una fila por aeropuerto, con coordenadas completas.

Origen: bronze.airports, más 3 coordenadas que faltaban en el CSV y se
completaron con fuentes externas.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from flights.common.quality import Check, basic_checks

COMMENT = (
    "Aeropuertos limpios: códigos en mayúsculas, coordenadas numéricas y completas "
    "(3 completadas a mano, marcadas en coordinates_corrected). Origen: bronze.airports."
)

# Aeropuertos sin coordenadas en el CSV de Kaggle. Valores tomados de fuentes externas.
COORDINATE_CORRECTIONS = [
    ("ECP", 30.35824, -85.79560),  # Northwest Florida Beaches International
    ("PBG", 44.65094, -73.46814),  # Plattsburgh International
    ("UST", 29.95920, -81.33980),  # Northeast Florida Regional (St. Augustine)
]


def normalize_airports(bronze: DataFrame) -> DataFrame:
    """Recorta espacios, pasa códigos a mayúsculas y coordenadas a número."""
    return bronze.select(
        F.upper(F.trim(F.col("IATA_CODE"))).alias("airport_code"),
        F.trim(F.col("AIRPORT")).alias("airport_name"),
        F.trim(F.col("CITY")).alias("city"),
        F.upper(F.trim(F.col("STATE"))).alias("state"),
        F.upper(F.trim(F.col("COUNTRY"))).alias("country"),
        F.expr("try_cast(LATITUDE AS DOUBLE)").alias("latitude"),
        F.expr("try_cast(LONGITUDE AS DOUBLE)").alias("longitude"),
        "_source_file",
        "_ingested_at",
        "_batch_id",
    )


def build_silver_airports(spark: SparkSession, bronze: DataFrame) -> DataFrame:
    """Normaliza y completa las coordenadas faltantes. Solo completa las que
    están vacías: nunca pisa una coordenada que vino en el CSV."""
    corrections = spark.createDataFrame(
        COORDINATE_CORRECTIONS, "airport_code string, _lat double, _lon double"
    )
    airports = normalize_airports(bronze).join(corrections, "airport_code", "left")

    corrected = (F.col("latitude").isNull() & F.col("_lat").isNotNull()) | (
        F.col("longitude").isNull() & F.col("_lon").isNotNull()
    )
    return (
        airports.withColumn("coordinates_corrected", corrected)
        .withColumn("latitude", F.coalesce("latitude", "_lat"))
        .withColumn("longitude", F.coalesce("longitude", "_lon"))
        .drop("_lat", "_lon")
    )


def airports_checks(silver: DataFrame, bronze: DataFrame) -> list[Check]:
    checks = basic_checks(silver, key=["airport_code"], required=["airport_code", "airport_name"])
    stats = silver.agg(
        F.count(F.when(F.col("latitude").isNull() | F.col("longitude").isNull(), 1)).alias("sin_coord"),
        F.count(
            F.when(~F.col("latitude").between(-90, 90) | ~F.col("longitude").between(-180, 180), 1)
        ).alias("fuera_de_rango"),
        F.count(F.when(F.col("coordinates_corrected"), 1)).alias("corregidos"),
    ).first()
    checks += [
        Check("filas_iguales_a_bronze", "Filas en Silver menos filas en Bronze", silver.count() - bronze.count()),
        Check("coordenadas_completas", "Aeropuertos sin latitud o longitud", stats["sin_coord"]),
        Check("coordenadas_en_rango", "Aeropuertos con latitud o longitud fuera de rango", stats["fuera_de_rango"]),
        Check(
            "coordenadas_corregidas",
            "Aeropuertos con coordenadas completadas a mano",
            stats["corregidos"],
            expected=len(COORDINATE_CORRECTIONS),
            severity="warning",
        ),
    ]
    return checks
