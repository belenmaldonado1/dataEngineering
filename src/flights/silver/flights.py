"""Silver: vuelos limpios, una fila por vuelo programado.

Origen: bronze.flights, más bronze.bts_airport_codes para corregir los vuelos
de octubre, que en el CSV de Kaggle vienen con un ID numérico de aeropuerto
en vez del código IATA.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from flights.common.quality import Check, basic_checks

COMMENT = (
    "Vuelos limpios: una fila por vuelo programado (incluye cancelados y desviados). Tipos numéricos, "
    "horarios HHMM con 4 dígitos, fecha y hora programada de salida, y códigos de aeropuerto de octubre "
    "corregidos con la BTS (originales en *_original). Clave: flight_id. Origen: bronze.flights y bronze.bts_airport_codes."
)

INTEGER_COLUMNS = [
    "year", "month", "day", "day_of_week", "departure_delay", "taxi_out", "scheduled_time",
    "elapsed_time", "air_time", "distance", "taxi_in", "arrival_delay", "diverted", "cancelled",
    "air_system_delay", "security_delay", "airline_delay", "late_aircraft_delay", "weather_delay",
]
TEXT_COLUMNS = [
    "airline", "flight_number", "tail_number", "origin_airport", "destination_airport",
    "cancellation_reason",
]
TIME_COLUMNS = [
    "scheduled_departure", "departure_time", "wheels_off", "wheels_on", "scheduled_arrival",
    "arrival_time",
]
REQUIRED = [
    "flight_date", "airline", "flight_number", "origin_airport", "destination_airport",
    "scheduled_departure", "scheduled_departure_datetime", "flight_id",
]

NUMERIC_CODE = "^[0-9]+$"


def _flight_id() -> F.Column:
    """Clave del vuelo: fecha, aerolínea, número, origen, destino y hora programada."""
    return F.sha2(
        F.concat_ws(
            "|",
            F.col("flight_date").cast("string"),
            "airline", "flight_number", "origin_airport", "destination_airport", "scheduled_departure",
        ),
        256,
    )


def normalize_flights(bronze: DataFrame) -> DataFrame:
    """Nombres en minúscula, tipos numéricos, textos sin espacios y en mayúscula,
    horarios HHMM con 4 dígitos, y fecha y hora programada de salida."""
    df = bronze.toDF(*[c.lower() for c in bronze.columns])

    for c in INTEGER_COLUMNS:
        df = df.withColumn(c, F.expr(f"try_cast({c} AS INT)"))
    for c in TEXT_COLUMNS:
        clean = F.upper(F.trim(F.col(c)))
        df = df.withColumn(c, F.when(clean != "", clean))
    df = df.withColumn(
        "flight_date",
        F.expr("try_cast(concat(year, '-', lpad(cast(month AS STRING), 2, '0'), '-', lpad(cast(day AS STRING), 2, '0')) AS DATE)"),
    )
    for c in TIME_COLUMNS:
        df = df.withColumn(c, F.when(F.trim(F.col(c)) != "", F.lpad(F.trim(F.col(c)), 4, "0")))

    # 2400 es medianoche al final del día: se pasa a las 00:00 del día siguiente.
    midnight = F.col("scheduled_departure") == "2400"
    df = (
        df.withColumn(
            "scheduled_departure_date",
            F.when(midnight, F.date_add("flight_date", 1)).otherwise(F.col("flight_date")),
        )
        .withColumn(
            "scheduled_departure_hhmm",
            F.when(midnight, F.lit("0000")).otherwise(F.col("scheduled_departure")),
        )
        .withColumn(
            "scheduled_departure_datetime",
            F.expr(
                "try_cast(concat(scheduled_departure_date, ' ', substring(scheduled_departure_hhmm, 1, 2), ':', "
                "substring(scheduled_departure_hhmm, 3, 2), ':00') AS TIMESTAMP_NTZ)"
            ),
        )
        .withColumn("scheduled_departure_hour", F.hour("scheduled_departure_datetime"))
    )
    return df.withColumn("flight_id", _flight_id())


def bts_airport_mapping(bts: DataFrame) -> DataFrame:
    """Tabla de equivalencias ID numérico de la BTS -> código IATA, armada con
    los aeropuertos de origen y de destino del archivo de la BTS."""
    origin = bts.select(
        F.trim("ORIGIN_AIRPORT_ID").alias("airport_id_bts"), F.upper(F.trim("ORIGIN")).alias("airport_code")
    )
    destination = bts.select(
        F.trim("DEST_AIRPORT_ID").alias("airport_id_bts"), F.upper(F.trim("DEST")).alias("airport_code")
    )
    return (
        origin.union(destination)
        .distinct()
        .filter(
            F.col("airport_id_bts").isNotNull()
            & F.col("airport_code").isNotNull()
            & (F.col("airport_id_bts") != "")
            & (F.col("airport_code") != "")
        )
    )


def fix_airport_codes(flights: DataFrame, mapping: DataFrame) -> DataFrame:
    """Reemplaza los IDs numéricos por el código IATA, conserva los originales,
    marca qué vuelos se corrigieron y recalcula la clave."""
    df = flights.withColumn("origin_airport_original", F.col("origin_airport")).withColumn(
        "destination_airport_original", F.col("destination_airport")
    )
    for side in ["origin", "destination"]:
        m = mapping.select(
            F.col("airport_id_bts").alias("_bts"), F.col("airport_code").alias("_iata")
        )
        df = (
            df.join(F.broadcast(m), F.col(f"{side}_airport") == F.col("_bts"), "left")
            .withColumn(f"{side}_airport", F.coalesce("_iata", f"{side}_airport"))
            .drop("_bts", "_iata")
        )
    return (
        df.withColumn("origin_airport_corrected", F.col("origin_airport") != F.col("origin_airport_original"))
        .withColumn(
            "destination_airport_corrected",
            F.col("destination_airport") != F.col("destination_airport_original"),
        )
        .withColumn(
            "airport_code_corrected",
            F.col("origin_airport_corrected") | F.col("destination_airport_corrected"),
        )
        .withColumn("flight_id_original", F.col("flight_id"))
        .withColumn("flight_id", _flight_id())
    )


def build_silver_flights(bronze: DataFrame, bts: DataFrame) -> DataFrame:
    return fix_airport_codes(normalize_flights(bronze), bts_airport_mapping(bts))


def _numeric_code(origin: str, destination: str) -> F.Column:
    return F.col(origin).rlike(NUMERIC_CODE) | F.col(destination).rlike(NUMERIC_CODE)


def mapping_checks(flights: DataFrame, mapping: DataFrame) -> list[Check]:
    """Antes de corregir: cada ID tiene un solo código IATA y todos los IDs
    numéricos de los vuelos tienen equivalencia."""
    ambiguous = mapping.groupBy("airport_id_bts").count().filter("count > 1").count()
    numeric = (
        flights.select(F.col("origin_airport").alias("c"))
        .union(flights.select(F.col("destination_airport").alias("c")))
        .filter(F.col("c").rlike(NUMERIC_CODE))
        .distinct()
    )
    missing = numeric.join(mapping, numeric.c == mapping.airport_id_bts, "left_anti").count()
    return [
        Check("equivalencias_sin_ambiguedad", "IDs de la BTS con más de un código IATA", ambiguous),
        Check("equivalencias_completas", "IDs numéricos de los vuelos sin equivalencia en la BTS", missing),
    ]


def flights_checks(
    silver: DataFrame, bronze: DataFrame, airports: DataFrame, airlines: DataFrame, weather_airports: DataFrame
) -> list[Check]:
    """Después de corregir. `airports`, `airlines` y `weather_airports` traen una
    columna `code` con los códigos válidos."""
    checks = basic_checks(silver, key=["flight_id"], required=REQUIRED)
    stats = silver.agg(
        F.count("*").alias("filas"),
        F.count(
            F.when(_numeric_code("origin_airport_original", "destination_airport_original"), 1)
        ).alias("con_id_numerico"),
        F.count(F.when(F.col("airport_code_corrected"), 1)).alias("corregidos"),
        F.count(F.when(_numeric_code("origin_airport", "destination_airport"), 1)).alias("numericos"),
    ).first()

    def without_match(column: str, valid: DataFrame) -> int:
        return silver.join(valid, F.col(column) == valid.code, "left_anti").count()

    top = (
        silver.groupBy("origin_airport").count()
        .orderBy(F.desc("count"), F.asc("origin_airport"))
        .limit(weather_airports.count())
        .select(F.col("origin_airport").alias("code"))
    )
    top_without_weather = top.join(weather_airports, "code", "left_anti").count()

    checks += [
        Check("filas_iguales_a_bronze", "Vuelos en Silver menos vuelos en Bronze", stats["filas"] - bronze.count()),
        Check(
            "corregidos_todos_los_ids",
            "Vuelos con ID numérico menos vuelos corregidos",
            stats["con_id_numerico"] - stats["corregidos"],
        ),
        Check("sin_ids_numericos", "Vuelos que todavía tienen un ID numérico de aeropuerto", stats["numericos"]),
        Check("origen_en_aeropuertos", "Vuelos con origen que no está en airports", without_match("origin_airport", airports)),
        Check(
            "destino_en_aeropuertos",
            "Vuelos con destino que no está en airports",
            without_match("destination_airport", airports),
        ),
        Check("aerolinea_en_aerolineas", "Vuelos con aerolínea que no está en airlines", without_match("airline", airlines)),
        Check(
            "clima_de_los_principales_origenes",
            "Aeropuertos entre los de más vuelos sin datos de clima",
            top_without_weather,
        ),
    ]
    return checks
