import pytest

from flights.gold.dim_airport import build_dim_airport, check_dim_airport

AIRPORTS_SCHEMA = (
    "airport_code string, airport_name string, city string, state string, country string, "
    "latitude double, longitude double, coordinates_corrected boolean, _batch_id string"
)
WEATHER_SCHEMA = "airport_code string, temperature_c double"


def _airports(spark):
    return spark.createDataFrame(
        [
            ("ATL", "Hartsfield-Jackson", "Atlanta", "GA", "USA", 33.64, -84.43, False, "b1"),
            ("ECP", "Northwest Florida", "Panama City", "FL", "USA", 30.36, -85.80, True, "b1"),
            ("ABR", "Aberdeen Regional", "Aberdeen", "SD", "USA", 45.45, -98.42, None, "b1"),
        ],
        AIRPORTS_SCHEMA,
    )


def _weather(spark, codes):
    # Varias horas por aeropuerto, como en silver.weather.
    return spark.createDataFrame([(c, 20.0) for c in codes for _ in range(3)], WEATHER_SCHEMA)


def test_build_marca_solo_los_aeropuertos_con_clima(spark):
    dim = build_dim_airport(_airports(spark), _weather(spark, ["ATL"]))

    marcas = {r.airport_code: r.has_weather for r in dim.collect()}
    assert marcas == {"ATL": True, "ECP": False, "ABR": False}


def test_build_no_duplica_aeropuertos_aunque_el_clima_tenga_muchas_horas(spark):
    dim = build_dim_airport(_airports(spark), _weather(spark, ["ATL"]))

    assert dim.count() == 3


def test_build_completa_coordinates_corrected_nulo_con_false(spark):
    dim = build_dim_airport(_airports(spark), _weather(spark, ["ATL"]))

    abr = dim.filter("airport_code = 'ABR'").first()
    assert abr.coordinates_corrected is False


def test_check_rechaza_aeropuertos_con_clima_que_no_estan_en_la_dimension(spark):
    weather = _weather(spark, ["ATL", "XXX"])
    dim = build_dim_airport(_airports(spark), weather)

    with pytest.raises(ValueError, match="clima"):
        check_dim_airport(dim, weather)
