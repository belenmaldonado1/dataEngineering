from datetime import date, datetime

import pytest

from flights.gold.dim_weather import build_dim_weather
from flights.gold.fact_flights import build_fact_flights, check_fact_flights

FLIGHT_COLUMNS = {
    "flight_id": "string",
    "flight_date": "date",
    "airline": "string",
    "flight_number": "string",
    "tail_number": "string",
    "origin_airport": "string",
    "destination_airport": "string",
    "scheduled_departure_datetime": "timestamp_ntz",
    "scheduled_arrival": "string",
    "scheduled_time": "int",
    "distance": "int",
    "departure_delay": "int",
    "taxi_out": "int",
    "air_time": "int",
    "elapsed_time": "int",
    "taxi_in": "int",
    "arrival_delay": "int",
    "air_system_delay": "int",
    "security_delay": "int",
    "airline_delay": "int",
    "late_aircraft_delay": "int",
    "weather_delay": "int",
    "cancelled": "int",
    "diverted": "int",
    "cancellation_reason": "string",
}
FLIGHTS_SCHEMA = ", ".join(f"{c} {t}" for c, t in FLIGHT_COLUMNS.items())

WEATHER_SCHEMA = (
    "airport_code string, weather_datetime_local timestamp_ntz, weather_datetime_utc timestamp_ntz, "
    "temperature_c double, precipitation_mm double, snowfall_cm double, "
    "wind_speed_kmh double, wind_gusts_kmh double, cloud_cover_pct double"
)


def _flight(**overrides):
    row = {
        "flight_id": "f1",
        "flight_date": date(2015, 1, 15),
        "airline": "DL",
        "flight_number": "100",
        "tail_number": "N1",
        "origin_airport": "ATL",
        "destination_airport": "LGA",
        "scheduled_departure_datetime": datetime(2015, 1, 15, 14, 35),
        "scheduled_arrival": "1655",
        "scheduled_time": 140,
        "distance": 762,
        "departure_delay": 22,
        "taxi_out": 15,
        "air_time": 110,
        "elapsed_time": 136,
        "taxi_in": 11,
        "arrival_delay": 18,
        "air_system_delay": None,
        "security_delay": None,
        "airline_delay": None,
        "late_aircraft_delay": None,
        "weather_delay": None,
        "cancelled": 0,
        "diverted": 0,
        "cancellation_reason": None,
    }
    row.update(overrides)
    return tuple(row[c] for c in FLIGHT_COLUMNS)


def _weather_row(airport, local, utc, precipitation=0.0, wind=5.0, snow=0.0, temperature=10.0):
    return (airport, local, utc, temperature, precipitation, snow, wind, wind * 1.5, 50.0)


def _build(spark, flights, weather):
    return build_fact_flights(
        spark.createDataFrame(flights, FLIGHTS_SCHEMA),
        spark.createDataFrame(weather, WEATHER_SCHEMA),
    )


def test_usa_el_clima_de_la_hora_redondeada_hacia_abajo(spark):
    weather = [
        _weather_row("ATL", datetime(2015, 1, 15, 14), datetime(2015, 1, 15, 19), precipitation=1.0, temperature=3.0),
        _weather_row("ATL", datetime(2015, 1, 15, 15), datetime(2015, 1, 15, 20), precipitation=9.0, temperature=4.0),
    ]
    row = _build(spark, [_flight()], weather).first()

    # Sale 14:35: toma el dato de las 14:00 (lluvia 13-14 h), no el de las 15:00.
    assert (row.precipitation_mm, row.temperature_c) == (1.0, 3.0)
    assert row.weather_key == 210
    assert row.weather_datetime_local == datetime(2015, 1, 15, 14)


def test_la_hora_repetida_del_cambio_de_horario_no_duplica_vuelos(spark):
    # 1 de noviembre: la 1:00 local ocurre dos veces (en UTC son las 5:00 y las 6:00).
    weather = [
        _weather_row("ATL", datetime(2015, 11, 1, 1), datetime(2015, 11, 1, 5), temperature=12.0),
        _weather_row("ATL", datetime(2015, 11, 1, 1), datetime(2015, 11, 1, 6), temperature=11.0),
    ]
    flight = _flight(flight_date=date(2015, 11, 1), scheduled_departure_datetime=datetime(2015, 11, 1, 1, 20))
    fact = _build(spark, [flight], weather)

    assert fact.count() == 1
    assert fact.first().temperature_c == 12.0  # la primera de las dos


def test_vuelo_de_un_aeropuerto_sin_clima_queda_con_sin_dato(spark):
    weather = [_weather_row("ATL", datetime(2015, 1, 15, 14), datetime(2015, 1, 15, 19))]
    row = _build(spark, [_flight(origin_airport="ABR")], weather).first()

    assert row.weather_key == 0
    assert row.temperature_c is None
    assert row.weather_datetime_local is None


def test_vuelo_cancelado_no_tiene_indicador_de_llegada(spark):
    flight = _flight(cancelled=1, cancellation_reason="B", departure_delay=None, arrival_delay=None)
    row = _build(spark, [flight], []).first()

    assert row.is_cancelled is True
    assert row.cancellation_reason_desc == "Clima"
    assert row.is_arrival_delayed_15 is None
    assert row.is_departure_delayed_15 is None


def test_vuelo_desviado_no_tiene_indicador_de_llegada(spark):
    row = _build(spark, [_flight(diverted=1, arrival_delay=None)], []).first()

    assert row.is_diverted is True
    assert row.is_arrival_delayed_15 is None


@pytest.mark.parametrize("arrival_delay, esperado", [(15, True), (14, False), (-5, False)])
def test_indicador_de_llegada_demorada_15_minutos(spark, arrival_delay, esperado):
    row = _build(spark, [_flight(arrival_delay=arrival_delay)], []).first()

    assert row.is_arrival_delayed_15 is esperado


def test_date_key_sale_de_la_fecha_del_vuelo(spark):
    row = _build(spark, [_flight()], []).first()

    assert row.date_key == 20150115


def _dims(spark):
    dim_date = spark.createDataFrame([(20150115,)], "date_key int")
    dim_airline = spark.createDataFrame([("DL",)], "airline_code string")
    dim_airport = spark.createDataFrame([("ATL",), ("LGA",)], "airport_code string")
    return dim_date, dim_airline, dim_airport, build_dim_weather(spark)


def test_check_acepta_una_tabla_con_todas_las_relaciones(spark):
    flights = spark.createDataFrame([_flight()], FLIGHTS_SCHEMA)
    fact = _build(spark, [_flight()], [])

    check_fact_flights(fact, flights, *_dims(spark))


def test_check_rechaza_un_vuelo_sin_aeropuerto_en_la_dimension(spark):
    flight = _flight(destination_airport="XXX")
    flights = spark.createDataFrame([flight], FLIGHTS_SCHEMA)
    fact = _build(spark, [flight], [])

    with pytest.raises(ValueError, match="destino"):
        check_fact_flights(fact, flights, *_dims(spark))
