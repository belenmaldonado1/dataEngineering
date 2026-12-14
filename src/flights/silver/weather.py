"""Silver: clima horario, una fila por aeropuerto y hora.

Origen: bronze.weather_raw (JSON de Open-Meteo, con las horas en hora local).
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from flights.common.quality import WARNING, Check

COMMENT = (
    "Clima horario de Open-Meteo (ERA5): una fila por aeropuerto y hora. Lluvia y nieve son lo "
    "acumulado en la hora anterior. weather_datetime_utc es la hora exacta; weather_datetime_local, "
    "la hora local con horario de verano (la que se cruza con los vuelos). Origen: bronze.weather_raw."
)

JSON_SCHEMA = """
STRUCT<
  latitude: DOUBLE, longitude: DOUBLE, timezone: STRING, timezone_abbreviation: STRING,
  utc_offset_seconds: INT, hourly_units: MAP<STRING, STRING>,
  hourly: STRUCT<
    time: ARRAY<STRING>, temperature_2m: ARRAY<DOUBLE>, precipitation: ARRAY<DOUBLE>,
    snowfall: ARRAY<DOUBLE>, wind_speed_10m: ARRAY<DOUBLE>, wind_gusts_10m: ARRAY<DOUBLE>,
    cloud_cover: ARRAY<DOUBLE>
  >
>
"""

# Variable de la API -> columna en Silver.
HOURLY_COLUMNS = {
    "temperature_2m": "temperature_c",
    "precipitation": "precipitation_mm",
    "snowfall": "snowfall_cm",
    "wind_speed_10m": "wind_speed_kmh",
    "wind_gusts_10m": "wind_gusts_kmh",
    "cloud_cover": "cloud_cover_pct",
}


def parse_weather(bronze: DataFrame) -> DataFrame:
    """Interpreta el JSON de cada aeropuerto. Si no se puede leer, `weather_data` queda nulo."""
    return bronze.withColumn("weather_data", F.from_json("raw_json", JSON_SCHEMA))


def build_silver_weather(parsed: DataFrame) -> DataFrame:
    """Pasa de una fila por aeropuerto (con listas de horas) a una fila por hora,
    y calcula la hora en UTC y la hora local real.

    La API devuelve las horas con un único desfase (utc_offset_seconds), sin
    horario de verano. Por eso se pasa a UTC con ese desfase y después a hora
    local con la zona horaria, que sí aplica el horario de verano."""
    hourly = F.arrays_zip(
        F.col("weather_data.hourly.time").alias("time"),
        *[F.col(f"weather_data.hourly.{api}").alias(api) for api in HOURLY_COLUMNS],
    )
    w = parsed.select(
        F.upper(F.trim("airport_iata")).alias("airport_code"),
        F.col("weather_data.timezone").alias("timezone"),
        F.col("weather_data.utc_offset_seconds").alias("utc_offset_seconds"),
        F.col("weather_data.latitude").alias("weather_latitude"),
        F.col("weather_data.longitude").alias("weather_longitude"),
        F.explode(hourly).alias("h"),
        F.col("weather_data.hourly_units").alias("hourly_units"),
        "request_url",
        "source_file",
        "_ingested_at",
        "_batch_id",
    )
    w = w.select(
        "airport_code", "timezone", "utc_offset_seconds", "weather_latitude", "weather_longitude",
        F.col("h.time").alias("weather_time_original"),
        *[F.col(f"h.{api}").alias(col) for api, col in HOURLY_COLUMNS.items()],
        "hourly_units", "request_url", "source_file", "_ingested_at", "_batch_id",
    )
    w = (
        w.withColumn(
            "weather_datetime_api",
            F.expr("try_cast(replace(weather_time_original, 'T', ' ') AS TIMESTAMP_NTZ)"),
        )
        .withColumn("weather_date", F.to_date("weather_datetime_api"))
        .withColumn("weather_hour", F.hour("weather_datetime_api"))
        .withColumn(
            "weather_datetime_utc",
            F.expr("timestampadd(SECOND, -utc_offset_seconds, weather_datetime_api)").cast("timestamp_ntz"),
        )
        .withColumn(
            "weather_datetime_local",
            F.expr("convert_timezone('UTC', timezone, weather_datetime_utc)"),
        )
        .withColumn("local_time_adjusted", F.col("weather_datetime_api") != F.col("weather_datetime_local"))
    )
    return w.withColumn(
        "weather_id",
        F.sha2(F.concat_ws("|", "airport_code", F.col("weather_datetime_utc").cast("string")), 256),
    )


def weather_checks(parsed: DataFrame, silver: DataFrame) -> list[Check]:
    sizes = parsed.select(
        F.size("weather_data.hourly.time").alias("time"),
        *[F.size(f"weather_data.hourly.{api}").alias(api) for api in HOURLY_COLUMNS],
    )
    mismatch = F.lit(False)
    for api in HOURLY_COLUMNS:
        mismatch = mismatch | (F.col(api) != F.col("time"))
    raw = parsed.agg(
        F.count(
            F.when(F.col("weather_data").isNull() | F.col("weather_data.hourly.time").isNull(), 1)
        ).alias("invalidos"),
        F.sum(F.size("weather_data.hourly.time")).alias("horas"),
    ).first()
    inconsistent = sizes.filter(mismatch | (F.col("time") <= 0)).count()

    stats = silver.agg(
        F.count("*").alias("filas"),
        F.countDistinct("weather_id").alias("ids"),
        F.countDistinct("airport_code", "weather_datetime_utc").alias("aeropuerto_hora"),
        F.count(
            F.when(
                F.col("weather_datetime_utc").isNull()
                | F.col("weather_datetime_local").isNull()
                | F.col("weather_id").isNull(),
                1,
            )
        ).alias("sin_fecha"),
        F.count(
            F.when(
                (F.col("precipitation_mm") < 0)
                | (F.col("snowfall_cm") < 0)
                | (F.col("wind_speed_kmh") < 0)
                | (F.col("wind_gusts_kmh") < 0)
                | ~F.col("cloud_cover_pct").between(0, 100),
                1,
            )
        ).alias("fuera_de_rango"),
    ).first()

    return [
        Check("json_valido", "Aeropuertos cuya respuesta no se pudo leer", raw["invalidos"]),
        Check("listas_del_mismo_largo", "Aeropuertos con distinta cantidad de horas entre variables", inconsistent),
        Check("tabla_no_vacia", "La tabla tiene al menos una fila", int(stats["filas"] > 0), 1),
        Check("filas_iguales_al_json", "Horas en Silver menos horas en el JSON", stats["filas"] - (raw["horas"] or 0)),
        Check("clave_unica", "Filas con weather_id repetido", stats["filas"] - stats["ids"]),
        Check("una_fila_por_hora_utc", "Filas con aeropuerto y hora UTC repetidos", stats["filas"] - stats["aeropuerto_hora"]),
        Check("fechas_completas", "Filas sin hora UTC, hora local o clave", stats["sin_fecha"]),
        Check("valores_en_rango", "Horas con lluvia, nieve o viento negativos o nubosidad fuera de 0–100", stats["fuera_de_rango"], severity=WARNING),
    ]
