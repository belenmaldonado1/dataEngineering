"""Escritura de tablas Gold, re-ejecutable sin duplicar datos."""

from pyspark.sql import DataFrame, SparkSession


def overwrite_table(spark: SparkSession, df: DataFrame, table: str, ddl: str) -> None:
    """Crea la tabla si no existe (con su clave y comentarios) y reemplaza
    todos sus datos. Correrlo varias veces deja siempre el mismo resultado."""
    spark.sql(ddl.format(table=table))

    columns = spark.table(table).columns
    df.select(*columns).createOrReplaceTempView("_filas_nuevas")
    spark.sql(f"INSERT OVERWRITE {table} SELECT * FROM _filas_nuevas")
