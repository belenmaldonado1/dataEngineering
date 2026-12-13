import pytest

from flights.gold.dim_airline import build_dim_airline, check_dim_airline

DIM_SCHEMA = "airline_code string, airline_name string"


def test_build_conserva_solo_las_columnas_de_la_dimension(spark):
    silver = spark.createDataFrame(
        [("AA", "American Airlines Inc.", "b1")],
        "airline_code string, airline_name string, _batch_id string",
    )

    dim = build_dim_airline(silver)

    assert dim.columns == ["airline_code", "airline_name"]
    assert dim.count() == 1


def test_check_acepta_una_dimension_valida(spark):
    dim = spark.createDataFrame([("AA", "American"), ("DL", "Delta")], DIM_SCHEMA)

    check_dim_airline(dim)


def test_check_rechaza_codigos_duplicados(spark):
    dim = spark.createDataFrame([("AA", "American"), ("AA", "Otra")], DIM_SCHEMA)

    with pytest.raises(ValueError, match="duplicadas"):
        check_dim_airline(dim)
