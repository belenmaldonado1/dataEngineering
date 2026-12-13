"""Dimensión clima del modelo estrella (Gold A).

Grano: una fila por combinación de categorías de lluvia, viento y nieve, más
una fila "Sin dato" (weather_key = 0) para los vuelos sin clima.
Clave: weather_key = 100 * nivel de lluvia + 10 * nivel de viento + nieve (0/1).
Ejemplo: 231 = lluvia Leve (2), viento Fuerte (3), con nieve (1).

Los cortes se justifican en exploracion/01_cortes_clima.ipynb y docs/decisiones.md.
"""

from itertools import product

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from flights.common.quality import check_table

# (nivel, categoría, desde incluido, hasta excluido). None = sin límite.
PRECIPITATION_LEVELS = [
    (1, "Sin lluvia", None, 0.1),
    (2, "Leve", 0.1, 2.5),
    (3, "Moderada", 2.5, 7.6),
    (4, "Fuerte", 7.6, None),
]
WIND_LEVELS = [
    (1, "Calmo", None, 15.0),
    (2, "Moderado", 15.0, 25.0),
    (3, "Fuerte", 25.0, None),
]
SNOW_LEVELS = [
    (0, "Sin nieve"),
    (1, "Con nieve"),
]

NO_DATA_KEY = 0
NO_DATA = "Sin dato"

DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  weather_key INT NOT NULL COMMENT 'Clave: 100 * nivel de lluvia + 10 * nivel de viento + nieve (0/1). 0 = Sin dato. Clave primaria.',
  precipitation_category STRING NOT NULL COMMENT 'Lluvia en la hora previa a la salida: Sin lluvia, Leve, Moderada, Fuerte o Sin dato.',
  precipitation_range STRING NOT NULL COMMENT 'Rango de la categoría de lluvia, en mm.',
  precipitation_level INT NOT NULL COMMENT 'Orden de la categoría de lluvia (0 = Sin dato, 1 = Sin lluvia ... 4 = Fuerte).',
  wind_category STRING NOT NULL COMMENT 'Viento medio a 10 m: Calmo, Moderado, Fuerte o Sin dato.',
  wind_range STRING NOT NULL COMMENT 'Rango de la categoría de viento, en km/h.',
  wind_level INT NOT NULL COMMENT 'Orden de la categoría de viento (0 = Sin dato, 1 = Calmo ... 3 = Fuerte).',
  snow_category STRING NOT NULL COMMENT 'Con nieve (nevada mayor a 0 en la hora previa), Sin nieve o Sin dato.',
  has_weather_data BOOLEAN NOT NULL COMMENT 'False solo en la fila Sin dato (vuelos de aeropuertos fuera de los 50 con clima).',
  CONSTRAINT pk_dim_weather PRIMARY KEY (weather_key)
)
COMMENT 'Dimensión clima: una fila por combinación de categorías de lluvia, viento y nieve, más la fila Sin dato (weather_key 0). Cortes justificados en exploracion/01_cortes_clima.ipynb.'
"""


def _range_label(low, high, unit: str) -> str:
    fmt = lambda x: f"{x:g}".replace(".", ",")
    if low is None:
        return f"menos de {fmt(high)} {unit}"
    if high is None:
        return f"{fmt(low)} {unit} o más"
    return f"{fmt(low)} a {fmt(high)} {unit}"


def _level(value: Column, levels) -> Column:
    """Nivel de la categoría en la que cae el valor. Nulo si el valor es nulo."""
    expr = None
    for level, _, low, high in levels:
        if low is None:
            cond = value < high
        elif high is None:
            cond = value >= low
        else:
            cond = (value >= low) & (value < high)
        expr = F.when(cond, level) if expr is None else expr.when(cond, level)
    return expr


def weather_key(precipitation_mm: Column, wind_speed_kmh: Column, snowfall_cm: Column) -> Column:
    """Calcula la clave de dim_weather a partir de los valores de clima.
    Si falta cualquiera de los tres valores, devuelve 0 (Sin dato)."""
    snow = F.when(snowfall_cm > 0, 1).when(snowfall_cm.isNotNull(), 0)
    key = (
        _level(precipitation_mm, PRECIPITATION_LEVELS) * 100
        + _level(wind_speed_kmh, WIND_LEVELS) * 10
        + snow
    )
    return F.coalesce(key, F.lit(NO_DATA_KEY))


def build_dim_weather(spark: SparkSession) -> DataFrame:
    """Genera todas las combinaciones de categorías más la fila Sin dato."""
    rows = [(NO_DATA_KEY, NO_DATA, NO_DATA, 0, NO_DATA, NO_DATA, 0, NO_DATA, False)]
    for (p, p_cat, p_lo, p_hi), (w, w_cat, w_lo, w_hi), (s, s_cat) in product(
        PRECIPITATION_LEVELS, WIND_LEVELS, SNOW_LEVELS
    ):
        rows.append((
            p * 100 + w * 10 + s,
            p_cat, _range_label(p_lo, p_hi, "mm"), p,
            w_cat, _range_label(w_lo, w_hi, "km/h"), w,
            s_cat,
            True,
        ))

    return spark.createDataFrame(
        rows,
        "weather_key int, precipitation_category string, precipitation_range string, "
        "precipitation_level int, wind_category string, wind_range string, wind_level int, "
        "snow_category string, has_weather_data boolean",
    )


def check_dim_weather(dim: DataFrame) -> None:
    """Corta la ejecución si falta alguna combinación o la fila Sin dato."""
    check_table(dim, "dim_weather", key=["weather_key"], required=["weather_key", "precipitation_category", "wind_category"])

    esperadas = len(PRECIPITATION_LEVELS) * len(WIND_LEVELS) * len(SNOW_LEVELS) + 1
    filas = dim.count()
    if filas != esperadas:
        raise ValueError(f"dim_weather tiene {filas} filas y se esperaban {esperadas}")

    if dim.filter(F.col("weather_key") == NO_DATA_KEY).count() != 1:
        raise ValueError("dim_weather no tiene la fila Sin dato (weather_key 0)")
