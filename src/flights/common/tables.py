"""Escritura de tablas Gold, re-ejecutable sin duplicar datos."""

from pyspark.sql import DataFrame, SparkSession


def overwrite_table(spark: SparkSession, df: DataFrame, table: str, ddl: str, **ddl_params: str) -> None:
    """Crea la tabla si no existe (con su clave y comentarios) y reemplaza
    todos sus datos. Correrlo varias veces deja siempre el mismo resultado.

    ddl_params completa otros valores de la estructura, por ejemplo el schema
    de las dimensiones a las que apuntan las claves foráneas."""
    spark.sql(ddl.format(table=table, **ddl_params))

    columns = spark.table(table).columns
    df.select(*columns).createOrReplaceTempView("_filas_nuevas")
    spark.sql(f"INSERT OVERWRITE {table} SELECT * FROM _filas_nuevas")
