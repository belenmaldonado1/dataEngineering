"""Tabla de entrenamiento para ML (Gold B): ml_flight_delay_training.

Pregunta: dado un vuelo programado, ¿llegará con 15 minutos o más de retraso?
Grano: un vuelo completado (ni cancelado ni desviado) con clima en el origen.
Clave: flight_id.
Origen: gold.fact_flights (vuelos con su clima ya cruzado, así el clima es el
mismo que en el modelo estrella), silver.weather (lluvia y nieve acumuladas) y
silver.holidays (calendario).

Regla: ninguna predictora usa información posterior a la salida programada.
Decisiones y evidencia: docs/decisiones.md y exploracion/02_tabla_ml.ipynb.
"""

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from flights.common.quality import check_table
from flights.gold.dim_date import build_dim_date
from flights.gold.fact_flights import weather_by_local_hour

# Disponibilidad de cada columna (momento en que se conoce).
_ID = "Identificador, no es predictora"
_TARGET = "Después del vuelo: es la variable objetivo"
_CAL = "Antes de la salida: calendario"
_PROG = "Antes de la salida: programación del vuelo"
_WEATHER = "Antes de la salida: supuesto de pronóstico perfecto en la hora de salida (dato de reanálisis)"
_HIST = "Antes de la salida: solo vuelos de los 7 días anteriores, nunca del mismo día"
_HIST28 = "Antes de la salida: solo vuelos de los 28 días anteriores, nunca del mismo día"

# Diccionario de datos: (nombre, tipo, descripción, origen, disponibilidad).
# De esta lista salen la estructura de la tabla, sus comentarios y la tabla del diccionario.
COLUMNS = [
    ("flight_id", "STRING", "Clave del vuelo", "fact_flights", _ID),
    ("flight_date", "DATE", "Fecha del vuelo", "fact_flights", _ID),
    ("split", "STRING", "Partición temporal: train (hasta train_end), validation (hasta validation_end) o test", "Calculada por fecha", _ID),
    ("target_arrival_delayed_15", "INT", "Variable objetivo: 1 si llegó con 15 minutos de demora o más, 0 si no", "fact_flights (ARRIVAL_DELAY)", _TARGET),
    ("month", "INT", "Mes (1 a 12)", "dim_date", _CAL),
    ("day_of_month", "INT", "Día del mes", "dim_date", _CAL),
    ("day_of_week", "INT", "Día de la semana: 1 = lunes, 7 = domingo", "dim_date", _CAL),
    ("week_of_year", "INT", "Semana del año (ISO 8601)", "dim_date", _CAL),
    ("is_weekend", "BOOLEAN", "Sábado o domingo", "dim_date", _CAL),
    ("is_holiday", "BOOLEAN", "Feriado en EE.UU. (federal o de algunos estados)", "silver.holidays", _CAL),
    ("is_national_holiday", "BOOLEAN", "Feriado público en todo el país", "silver.holidays", _CAL),
    ("days_to_national_holiday", "INT", "Días al feriado nacional más cercano, anterior o posterior (0 = es feriado)", "silver.holidays", _CAL),
    ("airline_code", "STRING", "Aerolínea (código IATA)", "fact_flights", _PROG),
    ("origin_airport_code", "STRING", "Aeropuerto de origen (código IATA)", "fact_flights", _PROG),
    ("destination_airport_code", "STRING", "Aeropuerto de destino (código IATA)", "fact_flights", _PROG),
    ("route", "STRING", "Ruta origen-destino", "fact_flights", _PROG),
    ("distance_miles", "INT", "Distancia en millas", "fact_flights", _PROG),
    ("scheduled_time_min", "INT", "Duración programada en minutos", "fact_flights", _PROG),
    ("scheduled_departure_hour", "INT", "Hora programada de salida (0 a 23), hora local", "fact_flights", _PROG),
    ("scheduled_arrival_hour", "INT", "Hora programada de llegada (0 a 23), hora local del destino", "fact_flights", _PROG),
    ("temperature_c", "DOUBLE", "Temperatura en el origen en grados C, a la hora de salida redondeada hacia abajo", "fact_flights (Open-Meteo)", _WEATHER),
    ("precipitation_mm", "DOUBLE", "Lluvia en el origen en mm, en la hora previa a la salida", "fact_flights (Open-Meteo)", _WEATHER),
    ("snowfall_cm", "DOUBLE", "Nieve en el origen en cm, en la hora previa a la salida", "fact_flights (Open-Meteo)", _WEATHER),
    ("wind_speed_kmh", "DOUBLE", "Viento medio a 10 m en el origen, en km/h", "fact_flights (Open-Meteo)", _WEATHER),
    ("wind_gusts_kmh", "DOUBLE", "Ráfagas de viento en el origen, en km/h", "fact_flights (Open-Meteo)", _WEATHER),
    ("cloud_cover_pct", "DOUBLE", "Nubosidad en el origen, en porcentaje", "fact_flights (Open-Meteo)", _WEATHER),
    ("precipitation_3h_mm", "DOUBLE", "Lluvia acumulada en el origen en las 3 horas previas, en mm", "silver.weather (Open-Meteo)", _WEATHER),
    ("snowfall_3h_cm", "DOUBLE", "Nieve acumulada en el origen en las 3 horas previas, en cm", "silver.weather (Open-Meteo)", _WEATHER),
    ("route_delay_rate_7d", "DOUBLE", "Proporción de llegadas demoradas 15 minutos o más en la ruta, 7 días anteriores. Nulo si hubo menos de 5 vuelos", "fact_flights", _HIST),
    ("route_flights_7d", "INT", "Vuelos completados en la ruta en los 7 días anteriores", "fact_flights", _HIST),
    ("airline_delay_rate_7d", "DOUBLE", "Proporción de llegadas demoradas de la aerolínea, 7 días anteriores. Nulo si hubo menos de 5 vuelos", "fact_flights", _HIST),
    ("airline_flights_7d", "INT", "Vuelos completados de la aerolínea en los 7 días anteriores", "fact_flights", _HIST),
    ("origin_delay_rate_7d", "DOUBLE", "Proporción de llegadas demoradas de los vuelos que salen del origen, 7 días anteriores. Nulo si hubo menos de 5 vuelos", "fact_flights", _HIST),
    ("origin_flights_7d", "INT", "Vuelos completados desde el origen en los 7 días anteriores", "fact_flights", _HIST),
    ("route_delay_rate_28d", "DOUBLE", "Proporción de llegadas demoradas 15 minutos o más en la ruta, 28 días anteriores. Nulo si hubo menos de 5 vuelos", "fact_flights", _HIST28),
    ("route_flights_28d", "INT", "Vuelos completados en la ruta en los 28 días anteriores", "fact_flights", _HIST28),
    ("airline_delay_rate_28d", "DOUBLE", "Proporción de llegadas demoradas de la aerolínea, 28 días anteriores. Nulo si hubo menos de 5 vuelos", "fact_flights", _HIST28),
    ("airline_flights_28d", "INT", "Vuelos completados de la aerolínea en los 28 días anteriores", "fact_flights", _HIST28),
    ("origin_delay_rate_28d", "DOUBLE", "Proporción de llegadas demoradas de los vuelos que salen del origen, 28 días anteriores. Nulo si hubo menos de 5 vuelos", "fact_flights", _HIST28),
    ("origin_flights_28d", "INT", "Vuelos completados desde el origen en los 28 días anteriores", "fact_flights", _HIST28),
]
NAMES = [c[0] for c in COLUMNS]

# Columnas de fact_flights que describen la operación real, el estado final o las
# causas del retraso: no pueden ser predictoras. tail_number tampoco, porque
# permite reconstruir el retraso del vuelo anterior del mismo avión.
FORBIDDEN = [
    "departure_delay_min", "taxi_out_min", "air_time_min", "elapsed_time_min", "taxi_in_min",
    "arrival_delay_min", "air_system_delay_min", "security_delay_min", "airline_delay_min",
    "late_aircraft_delay_min", "weather_delay_min", "is_cancelled", "is_diverted",
    "cancellation_reason", "cancellation_reason_desc", "is_departure_delayed_15",
    "is_arrival_delayed_15", "tail_number",
]

# Ventanas del historial: 7 días (lo que pasa ahora) y 28 días (cómo es de costumbre).
# Las dos son semanas completas: cada día de la semana aparece la misma cantidad de veces.
HISTORY_WINDOWS = [7, 28]
HISTORY_MIN_FLIGHTS = 5


def _sql_text(text: str) -> str:
    return text.replace("'", "")


def _table_ddl() -> str:
    cols = ",\n".join(
        f"  {name} {type_} COMMENT '{_sql_text(f'{desc}. Origen: {origin}. Disponible: {avail}.')}'"
        for name, type_, desc, origin, avail in COLUMNS
    )
    return (
        "CREATE TABLE IF NOT EXISTS {table} (\n"
        + cols
        + ",\n  CONSTRAINT pk_ml_flight_delay_training PRIMARY KEY (flight_id)\n)\n"
        + "COMMENT 'Entrenamiento de ML: un vuelo completado con clima en el origen por fila. "
        + "Objetivo: llegada con 15 minutos de demora o más. Predictoras disponibles antes de la salida programada. "
        + "Partición temporal en la columna split. Diccionario: ml_flight_delay_training_dictionary.'"
    )


DDL = _table_ddl()

DICTIONARY_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  column_name STRING NOT NULL COMMENT 'Nombre de la columna en ml_flight_delay_training.',
  data_type STRING NOT NULL COMMENT 'Tipo de dato.',
  description STRING NOT NULL COMMENT 'Descripción.',
  source STRING NOT NULL COMMENT 'Tabla o fuente de origen.',
  availability STRING NOT NULL COMMENT 'Momento en que el dato se conoce respecto de la salida programada.',
  position INT NOT NULL COMMENT 'Orden de la columna en la tabla.',
  CONSTRAINT pk_ml_flight_delay_training_dictionary PRIMARY KEY (column_name)
)
COMMENT 'Diccionario de datos de ml_flight_delay_training.'
"""

LOG_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  position INT NOT NULL COMMENT 'Orden de lectura.',
  category STRING NOT NULL COMMENT 'total, exclusion, poblacion o particion.',
  item STRING NOT NULL COMMENT 'Qué se cuenta.',
  flights BIGINT NOT NULL COMMENT 'Cantidad de vuelos.',
  pct_delayed DOUBLE COMMENT 'Porcentaje de vuelos demorados 15 minutos o más (solo población y particiones).'
)
COMMENT 'Registro de la última carga de ml_flight_delay_training: cuántos vuelos entran, cuántos se excluyen y por qué, y cómo se reparten por partición.'
"""


def _completed(fact: DataFrame) -> Column:
    return ~F.col("is_cancelled") & ~F.col("is_diverted")


def population(fact: DataFrame) -> DataFrame:
    """Vuelos completados (ni cancelados ni desviados) con clima en el origen."""
    return fact.filter(_completed(fact) & (F.col("weather_key") != 0))


def _with_day(df: DataFrame) -> DataFrame:
    flight_date = F.to_date(F.col("date_key").cast("string"), "yyyyMMdd")
    return df.withColumn("flight_date", flight_date).withColumn(
        "_day", F.datediff(flight_date, F.lit("1970-01-01"))
    )


def history(completed: DataFrame, keys: list[str], prefix: str, days: int) -> DataFrame:
    """Por cada clave y día, vuelos y proporción de llegadas demoradas en los `days`
    días anteriores (del día -days al día -1). Nunca incluye el mismo día: a la hora
    de salida todavía no se sabe cómo terminaron los vuelos de ese día."""
    daily = completed.groupBy(*keys, "_day").agg(
        F.count("*").alias("_n"),
        F.sum(F.col("is_arrival_delayed_15").cast("int")).alias("_d"),
    )
    previous = Window.partitionBy(*keys).orderBy("_day").rangeBetween(-days, -1)
    flights = F.coalesce(F.sum("_n").over(previous), F.lit(0))
    delayed = F.sum("_d").over(previous)

    return daily.select(
        *keys,
        "_day",
        F.when(flights >= HISTORY_MIN_FLIGHTS, delayed / flights).alias(f"{prefix}_delay_rate_{days}d"),
        flights.cast("int").alias(f"{prefix}_flights_{days}d"),
    )


def weather_3h(weather: DataFrame) -> DataFrame:
    """Lluvia y nieve acumuladas en las 3 horas previas a cada hora: suma la hora
    usada y las 2 anteriores (cada dato horario es lo caído en la hora previa)."""
    last_3h = Window.partitionBy("airport_code").orderBy("weather_datetime_utc").rowsBetween(-2, 0)
    acc = weather.withColumn(
        "precipitation_3h_mm", F.sum("precipitation_mm").over(last_3h)
    ).withColumn("snowfall_3h_cm", F.sum("snowfall_cm").over(last_3h))
    return weather_by_local_hour(acc, values=["precipitation_3h_mm", "snowfall_3h_cm"]).drop(
        "weather_datetime_local"
    )


def calendar_features(spark: SparkSession, start_date: str, end_date: str, holidays: DataFrame) -> DataFrame:
    """Calendario de dim_date más la distancia al feriado nacional más cercano."""
    cal = build_dim_date(spark, start_date, end_date, holidays)
    national = cal.filter(F.col("is_national_holiday")).select(F.col("full_date").alias("_h"))
    distance = (
        cal.select("date_key", "full_date")
        .crossJoin(national)
        .groupBy("date_key")
        .agg(F.min(F.abs(F.datediff("full_date", "_h"))).alias("days_to_national_holiday"))
    )
    return cal.join(distance, "date_key", "left").select(
        "date_key",
        "month",
        F.col("day").alias("day_of_month"),
        "day_of_week",
        "week_of_year",
        "is_weekend",
        "is_holiday",
        "is_national_holiday",
        "days_to_national_holiday",
    )


def split_column(flight_date: Column, train_end: str, validation_end: str) -> Column:
    """train hasta train_end (incluido), validation hasta validation_end (incluido), test después."""
    return (
        F.when(flight_date <= F.lit(train_end).cast("date"), "train")
        .when(flight_date <= F.lit(validation_end).cast("date"), "validation")
        .otherwise("test")
    )


def build_ml_training(
    spark: SparkSession,
    fact: DataFrame,
    weather: DataFrame,
    holidays: DataFrame,
    start_date: str,
    end_date: str,
    train_end: str,
    validation_end: str,
) -> DataFrame:
    """Arma la tabla de entrenamiento a partir de fact_flights."""
    completed = _with_day(fact.filter(_completed(fact)))
    ml = _with_day(population(fact))

    for keys, prefix in [
        (["origin_airport_code", "destination_airport_code"], "route"),
        (["airline_code"], "airline"),
        (["origin_airport_code"], "origin"),
    ]:
        for days in HISTORY_WINDOWS:
            ml = ml.join(history(completed, keys, prefix, days), [*keys, "_day"], "left")

    acc = weather_3h(weather)
    ml = ml.join(
        acc,
        (F.col("origin_airport_code") == F.col("_w_airport"))
        & (F.to_date("weather_datetime_local") == F.col("_w_date"))
        & (F.hour("weather_datetime_local") == F.col("_w_hour")),
        "left",
    )

    ml = ml.join(calendar_features(spark, start_date, end_date, holidays), "date_key", "left")

    return (
        ml
        .withColumn("split", split_column(F.col("flight_date"), train_end, validation_end))
        .withColumn("target_arrival_delayed_15", F.col("is_arrival_delayed_15").cast("int"))
        .withColumn("route", F.concat_ws("-", "origin_airport_code", "destination_airport_code"))
        .withColumn(
            "scheduled_arrival_hour",
            F.expr("try_cast(substring(scheduled_arrival_hhmm, 1, 2) AS INT) % 24"),
        )
        .select(*NAMES)
    )


def build_dictionary(spark: SparkSession) -> DataFrame:
    """Diccionario de datos de la tabla de ML, como tabla."""
    rows = [(n, t, d, o, a, i + 1) for i, (n, t, d, o, a) in enumerate(COLUMNS)]
    return spark.createDataFrame(
        rows,
        "column_name string, data_type string, description string, source string, availability string, position int",
    )


def build_log(spark: SparkSession, fact: DataFrame, ml: DataFrame) -> DataFrame:
    """Registro de filas: total, exclusiones con su motivo, población y particiones."""
    s = fact.agg(
        F.count("*").alias("total"),
        F.count_if(F.col("is_cancelled")).alias("cancelados"),
        F.count_if(F.col("is_diverted")).alias("desviados"),
        F.count_if(_completed(fact) & (F.col("weather_key") == 0)).alias("sin_clima"),
    ).first()

    by_split = {
        r.split: (r.flights, r.pct)
        for r in ml.groupBy("split").agg(
            F.count("*").alias("flights"),
            F.round(F.avg("target_arrival_delayed_15") * 100, 1).alias("pct"),
        ).collect()
    }
    pop = ml.agg(
        F.count("*").alias("flights"),
        F.round(F.avg("target_arrival_delayed_15") * 100, 1).alias("pct"),
    ).first()

    rows = [
        (1, "total", "Vuelos en fact_flights", s.total, None),
        (2, "exclusion", "Cancelados (no hay llegada)", s.cancelados, None),
        (3, "exclusion", "Desviados (no llegan al destino programado)", s.desviados, None),
        (4, "exclusion", "Completados sin clima en el origen (fuera de los 50 aeropuertos)", s.sin_clima, None),
        (5, "poblacion", "Vuelos en la tabla de ML", pop.flights, pop.pct),
    ]
    for i, name in enumerate(["train", "validation", "test"]):
        flights, pct = by_split.get(name, (0, None))
        rows.append((6 + i, "particion", name, flights, pct))

    return spark.createDataFrame(
        rows, "position int, category string, item string, flights long, pct_delayed double"
    )


def check_ml_training(ml: DataFrame, fact: DataFrame) -> None:
    """Corta la ejecución si se perdieron o duplicaron vuelos, si se coló una
    columna prohibida o si alguna partición quedó vacía."""
    prohibidas = sorted(set(ml.columns) & set(FORBIDDEN))
    if prohibidas:
        raise ValueError(f"La tabla de ML tiene columnas prohibidas (fuga de información): {prohibidas}")

    check_table(
        ml,
        "ml_flight_delay_training",
        key=["flight_id"],
        # Los tres valores de clima con los que se define que el vuelo tiene clima.
        required=[
            "flight_id", "flight_date", "split", "target_arrival_delayed_15",
            "precipitation_mm", "wind_speed_kmh", "snowfall_cm",
        ],
    )

    esperados = population(fact).count()
    filas = ml.count()
    if filas != esperados:
        raise ValueError(f"La tabla de ML tiene {filas} vuelos y la población tiene {esperados}")

    particiones = {r.split for r in ml.select("split").distinct().collect()}
    faltan = {"train", "validation", "test"} - particiones
    if faltan:
        raise ValueError(f"Particiones vacías: {sorted(faltan)}")
