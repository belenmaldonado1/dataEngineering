import pytest

from flights.common.quality import (
    ERROR,
    WARNING,
    Check,
    basic_checks,
    check_table,
    checks_dataframe,
    enforce,
)

SCHEMA = "code string, name string"


def by_name(checks):
    return {c.name: c for c in checks}


def test_basic_checks_pasan_con_una_tabla_valida(spark):
    df = spark.createDataFrame([("AA", "American"), ("DL", "Delta")], SCHEMA)

    checks = basic_checks(df, key=["code"], required=["code", "name"])

    assert all(c.passed for c in checks)
    assert set(by_name(checks)) == {"tabla_no_vacia", "clave_unica", "sin_nulos_code", "sin_nulos_name"}


def test_basic_checks_cuentan_vacios_como_nulos_y_claves_repetidas(spark):
    df = spark.createDataFrame([("AA", "American"), ("AA", "  "), ("DL", None)], SCHEMA)

    checks = by_name(basic_checks(df, key=["code"], required=["code", "name"]))

    assert checks["clave_unica"].observed == 1
    assert checks["sin_nulos_name"].observed == 2
    assert checks["sin_nulos_code"].passed


def test_basic_checks_detectan_tabla_vacia(spark):
    checks = by_name(basic_checks(spark.createDataFrame([], SCHEMA), key=["code"], required=["code"]))

    assert not checks["tabla_no_vacia"].passed


def test_enforce_corta_solo_por_errores():
    warning = Check("aviso", "Algo raro pero aceptable", observed=3, severity=WARNING)
    enforce([warning], "prueba")  # no corta

    error = Check("grave", "Algo que no puede pasar", observed=1, severity=ERROR)
    with pytest.raises(ValueError, match="grave: obtenido 1, esperado 0"):
        enforce([warning, error], "prueba")


def test_los_resultados_se_registran_aunque_fallen(spark):
    checks = [
        Check("ok", "Pasa", observed=0),
        Check("falla", "No pasa", observed=2),
    ]

    rows = {r.check_name: r for r in checks_dataframe(spark, checks, "silver", "prueba", "run-1").collect()}

    assert rows["ok"].passed and not rows["falla"].passed
    assert rows["falla"].observed == 2 and rows["falla"].expected == 0
    assert rows["falla"].run_id == "run-1" and rows["falla"].table_name == "prueba"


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
