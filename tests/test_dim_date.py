from datetime import date

import pytest

from flights.gold.dim_date import build_dim_date, check_dim_date

HOLIDAYS_SCHEMA = "holiday_date date, holiday_name string, is_national_public_holiday boolean"


def _holidays(spark, rows=None):
    rows = rows if rows is not None else [
        (date(2015, 1, 1), "New Year's Day", True),
        (date(2015, 1, 19), "Martin Luther King, Jr. Day", True),
    ]
    return spark.createDataFrame(rows, HOLIDAYS_SCHEMA)


def _dim(spark, start="2015-01-01", end="2015-01-31", holidays=None):
    return build_dim_date(spark, start, end, holidays if holidays is not None else _holidays(spark))


def _day(dim, date_key):
    return dim.filter(f"date_key = {date_key}").first()


def test_genera_un_dia_por_fila_con_los_extremos_incluidos(spark):
    assert _dim(spark).count() == 31


def test_date_key_tiene_formato_aaaammdd(spark):
    row = _day(_dim(spark), 20150119)

    assert row.full_date == date(2015, 1, 19)


def test_la_semana_empieza_el_lunes_como_en_los_vuelos(spark):
    lunes = _day(_dim(spark), 20150105)
    domingo = _day(_dim(spark), 20150104)

    assert (lunes.day_of_week, lunes.day_name, lunes.is_weekend) == (1, "Lunes", False)
    assert (domingo.day_of_week, domingo.day_name, domingo.is_weekend) == (7, "Domingo", True)


def test_marca_los_feriados(spark):
    dim = _dim(spark)

    assert _day(dim, 20150119).holiday_name == "Martin Luther King, Jr. Day"
    assert _day(dim, 20150120).is_holiday is False
    assert _day(dim, 20150120).is_national_holiday is False


def test_dos_feriados_el_mismo_dia_quedan_en_una_sola_fila(spark):
    holidays = _holidays(spark, [
        (date(2015, 1, 19), "Martin Luther King, Jr. Day", True),
        (date(2015, 1, 19), "Robert E. Lee Day", False),
    ])
    dim = _dim(spark, holidays=holidays)

    assert dim.count() == 31
    row = _day(dim, 20150119)
    assert row.holiday_name == "Martin Luther King, Jr. Day / Robert E. Lee Day"
    assert row.is_national_holiday is True


def test_check_acepta_una_dimension_valida(spark):
    holidays = _holidays(spark)

    check_dim_date(_dim(spark, holidays=holidays), "2015-01-01", "2015-01-31", holidays)


def test_check_rechaza_si_faltan_dias(spark):
    holidays = _holidays(spark)
    dim = _dim(spark, holidays=holidays).filter("date_key <> 20150110")

    with pytest.raises(ValueError, match="días"):
        check_dim_date(dim, "2015-01-01", "2015-01-31", holidays)
