from datetime import date, datetime

import pytest
from pyspark.sql import functions as F

from flights.gold.ml_training import (
    COLUMNS,
    DDL,
    FORBIDDEN,
    NAMES,
    build_ml_training,
    check_ml_training,
    split_column,
)

FACT_COLUMNS = {
    "flight_id": "string",
    "date_key": "int",
    "airline_code": "string",
    "origin_airport_code": "string",
    "destination_airport_code": "string",
    "weather_key": "int",
    "tail_number": "string",
    "scheduled_departure_hour": "int",
    "scheduled_arrival_hhmm": "string",
    "scheduled_time_min": "int",
    "distance_miles": "int",
    "departure_delay_min": "int",
    "arrival_delay_min": "int",
    "is_cancelled": "boolean",
    "is_diverted": "boolean",
    "is_departure_delayed_15": "boolean",
    "is_arrival_delayed_15": "boolean",
    "temperature_c": "double",
    "precipitation_mm": "double",
    "snowfall_cm": "double",
    "wind_speed_kmh": "double",
    "wind_gusts_kmh": "double",
    "cloud_cover_pct": "double",
    "weather_datetime_local": "timestamp_ntz",
}
FACT_SCHEMA = ", ".join(f"{c} {t}" for c, t in FACT_COLUMNS.items())

WEATHER_SCHEMA = (
    "airport_code string, weather_datetime_local timestamp_ntz, weather_datetime_utc timestamp_ntz, "
    "temperature_c double, precipitation_mm double, snowfall_cm double, "
    "wind_speed_kmh double, wind_gusts_kmh double, cloud_cover_pct double"
)
HOLIDAYS_SCHEMA = "holiday_date date, holiday_name string, is_national_public_holiday boolean"


def _fact_row(flight_id, day=15, delayed=False, **overrides):
    row = {
        "flight_id": flight_id,
        "date_key": 20150100 + day,
        "airline_code": "DL",
        "origin_airport_code": "ATL",
        "destination_airport_code": "LGA",
        "weather_key": 110,
        "tail_number": "N1",
        "scheduled_departure_hour": 14,
        "scheduled_arrival_hhmm": "1655",
        "scheduled_time_min": 140,
        "distance_miles": 762,
        "departure_delay_min": 30 if delayed else 0,
        "arrival_delay_min": 30 if delayed else 0,
        "is_cancelled": False,
        "is_diverted": False,
        "is_departure_delayed_15": delayed,
        "is_arrival_delayed_15": delayed,
        "temperature_c": 10.0,
        "precipitation_mm": 0.0,
        "snowfall_cm": 0.0,
        "wind_speed_kmh": 5.0,
        "wind_gusts_kmh": 8.0,
        "cloud_cover_pct": 50.0,
        "weather_datetime_local": datetime(2015, 1, day, 14),
    }
    row.update(overrides)
    return tuple(row[c] for c in FACT_COLUMNS)


def _holidays(spark):
    return spark.createDataFrame(
        [(date(2015, 1, 1), "New Year's Day", True), (date(2015, 1, 19), "Martin Luther King, Jr. Day", True)],
        HOLIDAYS_SCHEMA,
    )


def _build(spark, fact_rows, weather_rows=()):
    fact = spark.createDataFrame(fact_rows, FACT_SCHEMA)
    weather = spark.createDataFrame(list(weather_rows), WEATHER_SCHEMA)
    ml = build_ml_training(
        spark, fact, weather, _holidays(spark),
        "2015-01-01", "2015-01-31", "2015-01-10", "2015-01-20",
    )
    return fact, ml


def _row(ml, flight_id):
    return ml.filter(F.col("flight_id") == flight_id).first()


def test_la_poblacion_excluye_cancelados_desviados_y_sin_clima(spark):
    _, ml = _build(spark, [
        _fact_row("ok"),
        _fact_row("cancelado", is_cancelled=True, is_arrival_delayed_15=None),
        _fact_row("desviado", is_diverted=True, is_arrival_delayed_15=None),
        _fact_row("sin_clima", weather_key=0),
    ])

    assert {r.flight_id for r in ml.collect()} == {"ok"}


def test_ninguna_columna_prohibida_llega_a_la_tabla(spark):
    _, ml = _build(spark, [_fact_row("ok")])

    assert ml.columns == NAMES
    assert not set(ml.columns) & set(FORBIDDEN)


def test_el_historial_usa_los_dias_anteriores_y_nunca_el_mismo_dia(spark):
    rows = [_fact_row("objetivo", day=15, delayed=False)]
    rows += [_fact_row(f"previo_{i}", day=10, delayed=True) for i in range(6)]       # 5 días antes
    rows += [_fact_row(f"mismo_dia_{i}", day=15, delayed=False) for i in range(3)]   # mismo día: nunca cuenta
    rows += [_fact_row(f"viejo_{i}", day=7, delayed=False) for i in range(10)]       # 8 días antes
    _, ml = _build(spark, rows)

    row = _row(ml, "objetivo")
    # 7 días: solo los 6 vuelos de 5 días antes, todos demorados.
    assert row.route_flights_7d == 6
    assert row.route_delay_rate_7d == 1.0
    # 28 días: también los 10 de 8 días antes, ninguno demorado: 6 de 16.
    assert row.route_flights_28d == 16
    assert row.route_delay_rate_28d == pytest.approx(6 / 16)


def test_el_historial_queda_nulo_con_menos_de_5_vuelos_previos(spark):
    rows = [_fact_row("objetivo", day=15)] + [_fact_row(f"p{i}", day=12, delayed=True) for i in range(4)]
    _, ml = _build(spark, rows)

    row = _row(ml, "objetivo")
    assert row.route_flights_7d == 4
    assert row.route_delay_rate_7d is None


def test_el_historial_cuenta_vuelos_sin_clima_pero_no_cancelados(spark):
    rows = [_fact_row("objetivo", day=15)]
    rows += [_fact_row(f"sin_clima_{i}", day=14, weather_key=0) for i in range(5)]
    rows += [_fact_row(f"cancelado_{i}", day=14, is_cancelled=True, is_arrival_delayed_15=None) for i in range(5)]
    _, ml = _build(spark, rows)

    assert _row(ml, "objetivo").route_flights_7d == 5


def test_lluvia_acumulada_suma_las_3_horas_previas(spark):
    weather = [
        ("ATL", datetime(2015, 1, 15, h), datetime(2015, 1, 15, h + 5), 10.0, float(p), 0.0, 5.0, 8.0, 50.0)
        for h, p in [(11, 1), (12, 2), (13, 3), (14, 4)]
    ]
    _, ml = _build(spark, [_fact_row("objetivo")], weather)

    # El vuelo usa el dato de las 14:00: suma 14:00, 13:00 y 12:00 = 4 + 3 + 2.
    assert _row(ml, "objetivo").precipitation_3h_mm == 9.0


def test_dias_al_feriado_nacional_mas_cercano(spark):
    _, ml = _build(spark, [_fact_row("dia_15", day=15), _fact_row("dia_19", day=19)])

    assert _row(ml, "dia_15").days_to_national_holiday == 4
    assert _row(ml, "dia_19").days_to_national_holiday == 0


@pytest.mark.parametrize(
    "d, esperado",
    [(date(2015, 8, 31), "train"), (date(2015, 9, 1), "validation"),
     (date(2015, 10, 31), "validation"), (date(2015, 11, 1), "test")],
)
def test_particion_temporal_con_fechas_limite_incluidas(spark, d, esperado):
    df = spark.createDataFrame([(d,)], "d date")
    split = df.select(split_column(F.col("d"), "2015-08-31", "2015-10-31").alias("s")).first().s

    assert split == esperado


def test_la_hora_de_llegada_2400_es_la_hora_0(spark):
    _, ml = _build(spark, [_fact_row("medianoche", scheduled_arrival_hhmm="2400")])

    assert _row(ml, "medianoche").scheduled_arrival_hour == 0


def test_el_diccionario_documenta_todas_las_columnas_en_la_estructura(spark):
    assert DDL.count("Disponible:") == len(COLUMNS)
    assert all(len(c) == 5 and all(c) for c in COLUMNS)


def test_check_rechaza_una_columna_prohibida(spark):
    rows = [_fact_row("a", day=5), _fact_row("b", day=15), _fact_row("c", day=25)]
    fact, ml = _build(spark, rows)

    check_ml_training(ml, fact)
    with pytest.raises(ValueError, match="prohibidas"):
        check_ml_training(ml.withColumn("arrival_delay_min", F.lit(0)), fact)
