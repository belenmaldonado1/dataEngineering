import pytest
from pyspark.sql import functions as F

from flights.gold.dim_weather import build_dim_weather, check_dim_weather, weather_key

SCHEMA = "precipitation_mm double, wind_speed_kmh double, snowfall_cm double"


def _key(spark, precipitation, wind, snow):
    df = spark.createDataFrame([(precipitation, wind, snow)], SCHEMA)
    return df.select(
        weather_key(F.col("precipitation_mm"), F.col("wind_speed_kmh"), F.col("snowfall_cm")).alias("k")
    ).first().k


@pytest.mark.parametrize(
    "precipitation, wind, snow, esperado",
    [
        (0.0, 5.0, 0.0, 110),    # sin lluvia, calmo, sin nieve
        (1.0, 20.0, 0.0, 220),   # leve, moderado
        (5.0, 30.0, 0.0, 330),   # moderada, fuerte
        (10.0, 30.0, 0.3, 431),  # fuerte, fuerte, con nieve
    ],
)
def test_clasifica_el_clima_en_su_clave(spark, precipitation, wind, snow, esperado):
    assert _key(spark, precipitation, wind, snow) == esperado


def test_el_limite_inferior_pertenece_a_la_categoria_siguiente(spark):
    # 0,1 mm ya es Leve; 15 km/h ya es Moderado; 25 km/h ya es Fuerte.
    assert _key(spark, 0.1, 15.0, 0.0) == 220
    assert _key(spark, 0.0, 25.0, 0.0) == 130


def test_sin_dato_de_clima_devuelve_la_clave_0(spark):
    assert _key(spark, None, None, None) == 0
    assert _key(spark, 1.0, None, 0.0) == 0


def test_la_dimension_tiene_todas_las_combinaciones_y_sin_dato(spark):
    dim = build_dim_weather(spark)

    assert dim.count() == 4 * 3 * 2 + 1
    sin_dato = dim.filter("weather_key = 0").first()
    assert (sin_dato.precipitation_category, sin_dato.has_weather_data) == ("Sin dato", False)


def test_toda_clave_calculada_existe_en_la_dimension(spark):
    dim_keys = {r.weather_key for r in build_dim_weather(spark).collect()}

    for args in [(0.0, 0.0, 0.0), (3.0, 16.0, 1.0), (50.0, 60.0, 0.0), (None, 1.0, 0.0)]:
        assert _key(spark, *args) in dim_keys


def test_los_rangos_se_leen_en_castellano(spark):
    leve = build_dim_weather(spark).filter("weather_key = 210").first()

    assert leve.precipitation_range == "0,1 a 2,5 mm"
    assert leve.wind_range == "menos de 15 km/h"


def test_check_acepta_la_dimension_generada(spark):
    check_dim_weather(build_dim_weather(spark))


def test_check_rechaza_si_falta_la_fila_sin_dato(spark):
    dim = build_dim_weather(spark).filter("weather_key <> 0")

    with pytest.raises(ValueError):
        check_dim_weather(dim)
