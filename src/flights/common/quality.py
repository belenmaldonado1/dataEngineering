"""Controles de calidad que comparten todas las tablas."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def check_table(df: DataFrame, name: str, key: list[str], required: list[str]) -> None:
    """Corta la ejecución si la tabla está vacía, tiene nulos en columnas
    obligatorias o tiene la clave repetida."""
    aggs = [F.count("*").alias("_filas"), F.countDistinct(*key).alias("_claves")]
    aggs += [F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in required]
    stats = df.agg(*aggs).first().asDict()

    if stats["_filas"] == 0:
        raise ValueError(f"{name} está vacía")

    nulos = {c: stats[c] for c in required if stats[c] > 0}
    if nulos:
        raise ValueError(f"{name} tiene nulos en columnas obligatorias: {nulos}")

    if stats["_claves"] != stats["_filas"]:
        raise ValueError(f"{name} tiene claves duplicadas en {key}")
