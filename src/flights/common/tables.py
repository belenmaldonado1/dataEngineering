"""Escritura de tablas, re-ejecutable sin duplicar datos."""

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


def replace_table(spark: SparkSession, df: DataFrame, table: str, comment: str) -> None:
    """Reemplaza la tabla completa (datos y estructura) y le pone su descripción
    en Unity Catalog. La usan Bronze y Silver, cuya estructura sale de los datos:
    correrlo varias veces deja siempre el mismo resultado."""
    (
        df.write.mode("overwrite")
        .option("overwriteSchema", True)
        .saveAsTable(table)
    )
    spark.sql(f"COMMENT ON TABLE {table} IS '{comment.replace(chr(39), chr(39) * 2)}'")
