import pytest

from flights.common.quality import check_table

SCHEMA = "code string, name string"


def test_acepta_una_tabla_valida(spark):
    df = spark.createDataFrame([("AA", "American"), ("DL", "Delta")], SCHEMA)

    check_table(df, "prueba", key=["code"], required=["code", "name"])


def test_rechaza_una_tabla_vacia(spark):
    df = spark.createDataFrame([], SCHEMA)

    with pytest.raises(ValueError, match="vacía"):
        check_table(df, "prueba", key=["code"], required=["code"])


def test_rechaza_nulos_en_columnas_obligatorias(spark):
    df = spark.createDataFrame([("AA", None)], SCHEMA)

    with pytest.raises(ValueError, match="nulos"):
        check_table(df, "prueba", key=["code"], required=["code", "name"])


def test_rechaza_claves_duplicadas(spark):
    df = spark.createDataFrame([("AA", "American"), ("AA", "Otra")], SCHEMA)

    with pytest.raises(ValueError, match="duplicadas"):
        check_table(df, "prueba", key=["code"], required=["code"])
