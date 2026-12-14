import datetime as dt
import json

from pyspark.sql import Row
from pyspark.sql import functions as F

from flights.silver.airlines import airlines_checks, build_silver_airlines
from flights.silver.airports import airports_checks, build_silver_airports
from flights.silver.flights import (
    bts_airport_mapping,
    build_silver_flights,
    fix_airport_codes,
    flights_checks,
    mapping_checks,
    normalize_flights,
)
from flights.silver.holidays import build_silver_holidays, holidays_checks, parse_holidays
from flights.silver.weather import build_silver_weather, parse_weather, weather_checks

TRACE = ["_source_file", "_ingested_at", "_batch_id"]


def by_name(checks):
    return {c.name: c for c in checks}


def failed(checks):
    return [c.name for c in checks if not c.passed]


# --- Airlines -------------------------------------------------------------

def airlines_bronze(spark, rows):
    return spark.createDataFrame(
        [(code, name, "f.csv", None, "b1") for code, name in rows],
        "IATA_CODE string, AIRLINE string, _source_file string, _ingested_at timestamp, _batch_id string",
    )


def test_airlines_normaliza_codigo_y_nombre(spark):
    silver = build_silver_airlines(airlines_bronze(spark, [(" aa ", " American Airlines Inc. ")]))

    row = silver.first()
    assert (row.airline_code, row.airline_name) == ("AA", "American Airlines Inc.")
    assert silver.columns == ["airline_code", "airline_name", *TRACE]


def test_airlines_controles_detectan_codigo_repetido(spark):
    bronze = airlines_bronze(spark, [("AA", "American"), ("aa", "Otra")])

    checks = airlines_checks(build_silver_airlines(bronze), bronze)

    assert failed(checks) == ["clave_unica"]


# --- Airports -------------------------------------------------------------

def airports_bronze(spark, rows):
    return spark.createDataFrame(
        [(*r, "f.csv", None, "b1") for r in rows],
        "IATA_CODE string, AIRPORT string, CITY string, STATE string, COUNTRY string, "
        "LATITUDE string, LONGITUDE string, _source_file string, _ingested_at timestamp, _batch_id string",
    )


def test_airports_completa_solo_las_coordenadas_faltantes(spark):
    bronze = airports_bronze(
        spark,
        [
            ("ECP", "Northwest Florida Beaches", "Panama City", "fl", "usa", None, None),
            ("ATL", "Atlanta", "Atlanta", "GA", "USA", "33.64", "-84.43"),
        ],
    )

    silver = {r.airport_code: r for r in build_silver_airports(spark, bronze).collect()}

    assert silver["ECP"].coordinates_corrected and silver["ECP"].latitude == 30.35824
    assert silver["ECP"].state == "FL"
    assert not silver["ATL"].coordinates_corrected and silver["ATL"].latitude == 33.64


def test_airports_no_pisa_una_coordenada_que_vino_en_el_csv(spark):
    bronze = airports_bronze(spark, [("PBG", "Plattsburgh", "Plattsburgh", "NY", "USA", "44.0", "-73.0")])

    row = build_silver_airports(spark, bronze).first()

    assert row.latitude == 44.0 and not row.coordinates_corrected


def test_airports_controles_marcan_coordenadas_faltantes(spark):
    bronze = airports_bronze(spark, [("XXX", "Sin coordenadas", "X", "TX", "USA", None, "-90")])

    checks = by_name(airports_checks(build_silver_airports(spark, bronze), bronze))

    assert not checks["coordenadas_completas"].passed
    assert checks["coordenadas_corregidas"].severity == "warning"


# --- Flights --------------------------------------------------------------

FLIGHT_COLUMNS = [
    "YEAR", "MONTH", "DAY", "DAY_OF_WEEK", "AIRLINE", "FLIGHT_NUMBER", "TAIL_NUMBER", "ORIGIN_AIRPORT",
    "DESTINATION_AIRPORT", "SCHEDULED_DEPARTURE", "DEPARTURE_TIME", "DEPARTURE_DELAY", "TAXI_OUT",
    "WHEELS_OFF", "SCHEDULED_TIME", "ELAPSED_TIME", "AIR_TIME", "DISTANCE", "WHEELS_ON", "TAXI_IN",
    "SCHEDULED_ARRIVAL", "ARRIVAL_TIME", "ARRIVAL_DELAY", "DIVERTED", "CANCELLED", "CANCELLATION_REASON",
    "AIR_SYSTEM_DELAY", "SECURITY_DELAY", "AIRLINE_DELAY", "LATE_AIRCRAFT_DELAY", "WEATHER_DELAY",
]


def flights_bronze(spark, flights):
    """Cada vuelo es un dict con las columnas que interesan; el resto queda vacío."""
    defaults = {"YEAR": "2015", "MONTH": "1", "DAY": "1", "DAY_OF_WEEK": "4", "AIRLINE": "AA",
                "FLIGHT_NUMBER": "1", "SCHEDULED_DEPARTURE": "1435", "CANCELLED": "0", "DIVERTED": "0"}
    rows = [
        tuple({**defaults, **f}.get(c, "") for c in FLIGHT_COLUMNS) + ("f.csv", None, "b1") for f in flights
    ]
    schema = ", ".join(f"{c} string" for c in FLIGHT_COLUMNS) + ", _source_file string, _ingested_at timestamp, _batch_id string"
    return spark.createDataFrame(rows, schema)


def bts(spark, rows):
    return spark.createDataFrame(rows, "ORIGIN_AIRPORT_ID string, ORIGIN string, DEST_AIRPORT_ID string, DEST string")


def test_flights_tipos_horarios_y_fecha(spark):
    bronze = flights_bronze(
        spark,
        [{"ORIGIN_AIRPORT": "ATL", "DESTINATION_AIRPORT": "LGA", "SCHEDULED_DEPARTURE": "5",
          "DEPARTURE_DELAY": "-3", "TAIL_NUMBER": " n123 ", "CANCELLATION_REASON": " "}],
    )

    row = normalize_flights(bronze).first()

    assert row.flight_date == dt.date(2015, 1, 1)
    assert row.scheduled_departure == "0005"
    assert row.scheduled_departure_datetime == dt.datetime(2015, 1, 1, 0, 5)
    assert row.departure_delay == -3
    assert row.tail_number == "N123"
    assert row.cancellation_reason is None  # texto vacío pasa a nulo


def test_flights_2400_es_medianoche_del_dia_siguiente(spark):
    bronze = flights_bronze(spark, [{"ORIGIN_AIRPORT": "ATL", "DESTINATION_AIRPORT": "LGA",
                                     "SCHEDULED_DEPARTURE": "2400", "DAY": "31", "MONTH": "1"}])

    row = normalize_flights(bronze).first()

    assert row.flight_date == dt.date(2015, 1, 31)
    assert row.scheduled_departure_datetime == dt.datetime(2015, 2, 1, 0, 0)
    assert row.scheduled_departure_hour == 0


def test_flights_corrige_ids_numericos_y_recalcula_la_clave(spark):
    bronze = flights_bronze(
        spark,
        [
            {"MONTH": "10", "ORIGIN_AIRPORT": "10397", "DESTINATION_AIRPORT": "12953"},  # ATL -> LGA en IDs
            {"MONTH": "10", "ORIGIN_AIRPORT": "ATL", "DESTINATION_AIRPORT": "LGA", "FLIGHT_NUMBER": "2"},
        ],
    )
    mapping = bts(spark, [("10397", "ATL", "12953", "LGA")])

    rows = {r.flight_number: r for r in build_silver_flights(bronze, mapping).collect()}

    fixed = rows["1"]
    assert (fixed.origin_airport, fixed.destination_airport) == ("ATL", "LGA")
    assert (fixed.origin_airport_original, fixed.destination_airport_original) == ("10397", "12953")
    assert fixed.airport_code_corrected
    assert fixed.flight_id != fixed.flight_id_original
    assert not rows["2"].airport_code_corrected
    assert rows["2"].flight_id == rows["2"].flight_id_original


def test_flights_mapping_detecta_ids_ambiguos_y_faltantes(spark):
    flights = normalize_flights(
        flights_bronze(spark, [{"ORIGIN_AIRPORT": "10397", "DESTINATION_AIRPORT": "99999"}])
    )
    mapping = bts_airport_mapping(bts(spark, [("10397", "ATL", "10397", "XXX")]))

    checks = by_name(mapping_checks(flights, mapping))

    assert checks["equivalencias_sin_ambiguedad"].observed == 1
    assert checks["equivalencias_completas"].observed == 1  # 99999 no tiene equivalencia


def test_flights_controles_pasan_y_detectan_aeropuerto_desconocido(spark):
    bronze = flights_bronze(
        spark,
        [
            {"ORIGIN_AIRPORT": "10397", "DESTINATION_AIRPORT": "LGA"},
            {"ORIGIN_AIRPORT": "ATL", "DESTINATION_AIRPORT": "LGA", "FLIGHT_NUMBER": "2"},
        ],
    )
    silver = build_silver_flights(bronze, bts(spark, [("10397", "ATL", "12953", "LGA")]))

    def codes(*values):
        return spark.createDataFrame([(v,) for v in values], "code string")

    ok = flights_checks(silver, bronze, codes("ATL", "LGA"), codes("AA"), codes("ATL"))
    assert failed(ok) == []

    sin_lga = by_name(flights_checks(silver, bronze, codes("ATL"), codes("AA"), codes("ATL")))
    assert sin_lga["destino_en_aeropuertos"].observed == 2


# --- Weather --------------------------------------------------------------

def weather_bronze(spark, airport="ATL", times=None, timezone="America/New_York", offset=-18000):
    times = times or ["2015-01-01T00:00", "2015-01-01T01:00", "2015-01-01T02:00"]
    n = len(times)
    payload = {
        "latitude": 33.6, "longitude": -84.4, "timezone": timezone, "timezone_abbreviation": "EST",
        "utc_offset_seconds": offset, "hourly_units": {"precipitation": "mm"},
        "hourly": {
            "time": times, "temperature_2m": [1.0] * n, "precipitation": [0.5] * n, "snowfall": [0.0] * n,
            "wind_speed_10m": [10.0] * n, "wind_gusts_10m": [20.0] * n, "cloud_cover": [50.0] * n,
        },
    }
    return spark.createDataFrame(
        [(airport, "url", json.dumps(payload), "ATL.json", "2015-01-01", "2015-12-31", None, "b1")],
        "airport_iata string, request_url string, raw_json string, source_file string, "
        "start_date string, end_date string, _ingested_at timestamp, _batch_id string",
    )


def test_weather_una_fila_por_hora_con_utc_y_hora_local(spark):
    silver = build_silver_weather(parse_weather(weather_bronze(spark)))

    rows = silver.orderBy("weather_datetime_utc").collect()
    assert len(rows) == 3
    assert rows[0].weather_datetime_utc == dt.datetime(2015, 1, 1, 5, 0)  # 00:00 EST = 05:00 UTC
    assert rows[0].weather_datetime_local == dt.datetime(2015, 1, 1, 0, 0)
    assert rows[0].precipitation_mm == 0.5 and rows[0].wind_speed_kmh == 10.0


def test_weather_aplica_el_horario_de_verano_en_la_hora_local(spark):
    # En julio rige el horario de verano (EDT, UTC-4), pero la API usa un único desfase (UTC-5).
    silver = build_silver_weather(parse_weather(weather_bronze(spark, times=["2015-07-01T12:00"])))

    row = silver.first()
    assert row.weather_datetime_utc == dt.datetime(2015, 7, 1, 17, 0)
    assert row.weather_datetime_local == dt.datetime(2015, 7, 1, 13, 0)
    assert row.local_time_adjusted


def test_weather_controles_pasan_y_detectan_json_invalido(spark):
    parsed = parse_weather(weather_bronze(spark))
    assert failed(weather_checks(parsed, build_silver_weather(parsed))) == []

    broken = parse_weather(weather_bronze(spark).withColumn("raw_json", F.lit("no es json")))
    checks = by_name(weather_checks(broken, build_silver_weather(broken)))
    assert checks["json_valido"].observed == 1


# --- Holidays -------------------------------------------------------------

def holidays_bronze(spark, holidays):
    return spark.createDataFrame(
        [(2015, "url", json.dumps(holidays), None, "b1")],
        "year int, request_url string, raw_json string, _ingested_at timestamp, _batch_id string",
    )


def holiday(date, name, is_global=True, types=("Public",), counties=None):
    return {"date": date, "localName": name, "name": name, "countryCode": "US", "fixed": False,
            "global": is_global, "counties": counties, "launchYear": None, "types": list(types)}


def test_holidays_marca_los_feriados_publicos_nacionales(spark):
    parsed = parse_holidays(
        holidays_bronze(
            spark,
            [
                holiday("2015-07-04", "Independence Day"),
                holiday("2015-04-03", "Good Friday", is_global=False, counties=["US-TX"]),
                holiday("2015-02-14", "Valentine's Day", types=("Observance",)),
            ],
        )
    )

    rows = {r.holiday_name: r for r in build_silver_holidays(parsed).collect()}

    assert rows["Independence Day"].is_national_public_holiday
    assert not rows["Good Friday"].is_national_public_holiday  # vale solo en algunos estados
    assert not rows["Valentine's Day"].is_national_public_holiday  # no es de tipo Public
    assert rows["Independence Day"].holiday_date == dt.date(2015, 7, 4)


def test_holidays_controles_detectan_feriados_fuera_del_periodo(spark):
    parsed = parse_holidays(holidays_bronze(spark, [holiday("2015-07-04", "Independence Day")]))
    silver = build_silver_holidays(parsed)

    assert failed(holidays_checks(parsed, silver, "2015-01-01", "2015-12-31")) == []
    assert failed(holidays_checks(parsed, silver, "2016-01-01", "2016-12-31")) == ["dentro_del_periodo"]
