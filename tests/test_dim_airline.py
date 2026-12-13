import pytest

from flights.gold.dim_airline import build_dim_airline, check_dim_airline

SCHEMA = "airline_code string, airline_name string, _batch_id string"


def test_build_conserva_solo_las_columnas_de_la_dimension(spark):
    silver = spark.createDataFrame([("AA", "American Airlines Inc.", "b1")], SCHEMA)

    dim = build_dim_airline(silver)

    assert dim.columns == ["airline_code", "airline_name"]
    assert dim.count() == 1


def test_check_acepta_una_dimension_valida(spark):
    dim = spark.createDataFrame([("AA", "American"), ("DL", "Delta")], "airline_code string, airline_name string")

    check_dim_airline(dim)


def test_check_rechaza_codigos_duplicados(spark):
    dim = spark.createDataFrame([("AA", "American"), ("AA", "Otra")], "airline_code string, airline_name string")

    with pytest.raises(ValueError, match="duplicados"):
        check_dim_airline(dim)


def test_check_rechaza_codigos_nulos(spark):
    dim = spark.createDataFrame([(None, "Sin código")], "airline_code string, airline_name string")

    with pytest.raises(ValueError, match="códigos nulos"):
        check_dim_airline(dim)
