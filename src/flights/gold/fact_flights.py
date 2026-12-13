"""Tabla de hechos de vuelos del modelo estrella (Gold A).

Grano: un vuelo programado por fila, incluidos los cancelados y desviados.
Clave: flight_id (viene de Silver).
Origen: silver.flights + silver.weather (clima del aeropuerto de origen a la hora de salida).

Decisiones (ver docs/decisiones.md):
- Clima de la hora redondeada hacia abajo: un vuelo de las 14:35 toma el dato de
  las 14:00 (lluvia y nieve caídas entre 13:00 y 14:00). Solo usa información
  anterior a la salida programada.
- Hora local en los dos lados. El 1 de noviembre la 1:00 local ocurre dos veces
  (fin del horario de verano): se usa una sola fila de clima por hora local para
  no duplicar vuelos.
- is_arrival_delayed_15 es nulo en cancelados y desviados (no hay llegada).
- Vuelos de aeropuertos sin clima: weather_key 0 (Sin dato) y valores de clima nulos.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from flights.common.quality import check_table
from flights.gold.dim_date import date_key
from flights.gold.dim_weather import weather_key

DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  flight_id STRING NOT NULL COMMENT 'Clave del vuelo: hash de fecha, aerolínea, número, origen, destino y hora programada. Clave primaria.',
  date_key INT NOT NULL COMMENT 'Fecha del vuelo (AAAAMMDD). Clave foránea a dim_date.',
  airline_code STRING NOT NULL COMMENT 'Aerolínea. Clave foránea a dim_airline.',
  origin_airport_code STRING NOT NULL COMMENT 'Aeropuerto de origen. Clave foránea a dim_airport.',
  destination_airport_code STRING NOT NULL COMMENT 'Aeropuerto de destino. Clave foránea a dim_airport.',
  weather_key INT NOT NULL COMMENT 'Categoría de clima en el origen a la hora de salida. 0 = Sin dato. Clave foránea a dim_weather.',
  flight_number STRING COMMENT 'Número de vuelo.',
  tail_number STRING COMMENT 'Matrícula del avión.',
  scheduled_departure_datetime TIMESTAMP_NTZ COMMENT 'Fecha y hora programada de salida, hora local del origen.',
  scheduled_departure_hour INT COMMENT 'Hora programada de salida (0 a 23), hora local.',
  scheduled_arrival_hhmm STRING COMMENT 'Hora programada de llegada (HHMM), hora local del destino.',
  scheduled_time_min INT COMMENT 'Duración programada del vuelo, en minutos.',
  distance_miles INT COMMENT 'Distancia entre origen y destino, en millas.',
  departure_delay_min INT COMMENT 'Demora de salida en minutos (negativo = salió antes). Nulo si no salió.',
  taxi_out_min INT COMMENT 'Minutos desde la puerta hasta el despegue.',
  air_time_min INT COMMENT 'Minutos en el aire.',
  elapsed_time_min INT COMMENT 'Duración real del vuelo, en minutos.',
  taxi_in_min INT COMMENT 'Minutos desde el aterrizaje hasta la puerta.',
  arrival_delay_min INT COMMENT 'Demora de llegada en minutos (negativo = llegó antes). Nulo si no llegó.',
  air_system_delay_min INT COMMENT 'Minutos de demora atribuidos al sistema aéreo nacional.',
  security_delay_min INT COMMENT 'Minutos de demora atribuidos a seguridad.',
  airline_delay_min INT COMMENT 'Minutos de demora atribuidos a la aerolínea.',
  late_aircraft_delay_min INT COMMENT 'Minutos de demora por llegada tarde del avión anterior.',
  weather_delay_min INT COMMENT 'Minutos de demora atribuidos al clima.',
  is_cancelled BOOLEAN NOT NULL COMMENT 'True si el vuelo se canceló.',
  is_diverted BOOLEAN NOT NULL COMMENT 'True si el vuelo se desvió a otro aeropuerto.',
  cancellation_reason STRING COMMENT 'Motivo de cancelación: A, B, C o D. Nulo si no se canceló.',
  cancellation_reason_desc STRING COMMENT 'Motivo de cancelación: Aerolínea, Clima, Sistema aéreo nacional o Seguridad.',
  is_departure_delayed_15 BOOLEAN COMMENT 'True si salió con 15 minutos de demora o más. Nulo si no salió.',
  is_arrival_delayed_15 BOOLEAN COMMENT 'True si llegó con 15 minutos de demora o más. Nulo si se canceló o se desvió.',
  temperature_c DOUBLE COMMENT 'Temperatura en el origen (°C) a la hora de salida redondeada hacia abajo. Nulo sin clima.',
  precipitation_mm DOUBLE COMMENT 'Lluvia en el origen (mm) en la hora previa a la salida. Nulo sin clima.',
  snowfall_cm DOUBLE COMMENT 'Nieve en el origen (cm) en la hora previa a la salida. Nulo sin clima.',
  wind_speed_kmh DOUBLE COMMENT 'Viento medio a 10 m en el origen (km/h). Nulo sin clima.',
  wind_gusts_kmh DOUBLE COMMENT 'Ráfagas de viento en el origen (km/h). Nulo sin clima.',
  cloud_cover_pct DOUBLE COMMENT 'Nubosidad en el origen (%). Nulo sin clima.',
  weather_datetime_local TIMESTAMP_NTZ COMMENT 'Hora local del dato de clima usado (trazabilidad). Nulo sin clima.',
  CONSTRAINT pk_fact_flights PRIMARY KEY (flight_id),
  CONSTRAINT fk_fact_flights_date FOREIGN KEY (date_key) REFERENCES {gold}.dim_date (date_key),
  CONSTRAINT fk_fact_flights_airline FOREIGN KEY (airline_code) REFERENCES {gold}.dim_airline (airline_code),
  CONSTRAINT fk_fact_flights_origin FOREIGN KEY (origin_airport_code) REFERENCES {gold}.dim_airport (airport_code),
  CONSTRAINT fk_fact_flights_destination FOREIGN KEY (destination_airport_code) REFERENCES {gold}.dim_airport (airport_code),
  CONSTRAINT fk_fact_flights_weather FOREIGN KEY (weather_key) REFERENCES {gold}.dim_weather (weather_key)
)
COMMENT 'Hechos de vuelos: un vuelo programado por fila, incluidos cancelados y desviados, con el clima del origen a la hora de salida. Origen: silver.flights y silver.weather.'
"""

WEATHER_VALUES = [
    "temperature_c", "precipitation_mm", "snowfall_cm",
    "wind_speed_kmh", "wind_gusts_kmh", "cloud_cover_pct",
]

CANCELLATION_REASONS = {
    "A": "Aerolínea",
    "B": "Clima",
    "C": "Sistema aéreo nacional",
    "D": "Seguridad",
}


def weather_by_local_hour(weather: DataFrame, values: list[str] = WEATHER_VALUES) -> DataFrame:
    """Deja una fila de clima por aeropuerto, fecha y hora local, con las columnas de `values`.
    El 1 de noviembre la 1:00 se repite: se queda con la primera (la más temprana en UTC).
    La usan fact_flights y la tabla de ML, así las dos eligen la misma hora."""
    first = Window.partitionBy("airport_code", "_w_date", "_w_hour").orderBy("weather_datetime_utc")

    return (
        weather
        .withColumn("_w_date", F.to_date("weather_datetime_local"))
        .withColumn("_w_hour", F.hour("weather_datetime_local"))
        .withColumn("_n", F.row_number().over(first))
        .filter(F.col("_n") == 1)
        .select(
            F.col("airport_code").alias("_w_airport"),
            "_w_date",
            "_w_hour",
            "weather_datetime_local",
            *values,
        )
    )


def build_fact_flights(flights: DataFrame, weather: DataFrame) -> DataFrame:
    """Arma la tabla de hechos: cada vuelo de silver.flights con el clima de su
    origen a la hora de salida programada (redondeada hacia abajo)."""
    departure = F.col("scheduled_departure_datetime")
    flights = (
        flights
        .withColumn("_dep_date", F.to_date(departure))
        .withColumn("_dep_hour", F.hour(departure))
    )
    w = weather_by_local_hour(weather)

    joined = flights.join(
        w,
        (F.col("origin_airport") == F.col("_w_airport"))
        & (F.col("_dep_date") == F.col("_w_date"))
        & (F.col("_dep_hour") == F.col("_w_hour")),
        "left",
    )

    cancelled = F.col("cancelled") == 1
    diverted = F.col("diverted") == 1
    reason_desc = None
    for code, desc in CANCELLATION_REASONS.items():
        cond = F.col("cancellation_reason") == code
        reason_desc = F.when(cond, desc) if reason_desc is None else reason_desc.when(cond, desc)

    return joined.select(
        "flight_id",
        date_key(F.col("flight_date")).alias("date_key"),
        F.col("airline").alias("airline_code"),
        F.col("origin_airport").alias("origin_airport_code"),
        F.col("destination_airport").alias("destination_airport_code"),
        weather_key(F.col("precipitation_mm"), F.col("wind_speed_kmh"), F.col("snowfall_cm")).alias("weather_key"),
        "flight_number",
        "tail_number",
        "scheduled_departure_datetime",
        F.hour(departure).alias("scheduled_departure_hour"),
        F.col("scheduled_arrival").alias("scheduled_arrival_hhmm"),
        F.col("scheduled_time").alias("scheduled_time_min"),
        F.col("distance").alias("distance_miles"),
        F.col("departure_delay").alias("departure_delay_min"),
        F.col("taxi_out").alias("taxi_out_min"),
        F.col("air_time").alias("air_time_min"),
        F.col("elapsed_time").alias("elapsed_time_min"),
        F.col("taxi_in").alias("taxi_in_min"),
        F.col("arrival_delay").alias("arrival_delay_min"),
        F.col("air_system_delay").alias("air_system_delay_min"),
        F.col("security_delay").alias("security_delay_min"),
        F.col("airline_delay").alias("airline_delay_min"),
        F.col("late_aircraft_delay").alias("late_aircraft_delay_min"),
        F.col("weather_delay").alias("weather_delay_min"),
        F.coalesce(cancelled, F.lit(False)).alias("is_cancelled"),
        F.coalesce(diverted, F.lit(False)).alias("is_diverted"),
        "cancellation_reason",
        reason_desc.alias("cancellation_reason_desc"),
        F.when(F.col("departure_delay").isNotNull(), F.col("departure_delay") >= 15).alias("is_departure_delayed_15"),
        F.when(
            ~cancelled & ~diverted & F.col("arrival_delay").isNotNull(),
            F.col("arrival_delay") >= 15,
        ).alias("is_arrival_delayed_15"),
        *WEATHER_VALUES,
        "weather_datetime_local",
    )


def check_fact_flights(
    fact: DataFrame,
    flights: DataFrame,
    dim_date: DataFrame,
    dim_airline: DataFrame,
    dim_airport: DataFrame,
    dim_weather: DataFrame,
) -> None:
    """Corta la ejecución si se perdieron o duplicaron vuelos, o si algún vuelo
    no encuentra su fila en alguna dimensión (integridad referencial)."""
    check_table(
        fact,
        "fact_flights",
        key=["flight_id"],
        required=[
            "flight_id", "date_key", "airline_code",
            "origin_airport_code", "destination_airport_code", "weather_key",
        ],
    )

    esperados = flights.count()
    filas = fact.count()
    if filas != esperados:
        raise ValueError(f"fact_flights tiene {filas} vuelos y silver.flights tiene {esperados}")

    relaciones = [
        ("date_key", dim_date, "date_key", "dim_date"),
        ("airline_code", dim_airline, "airline_code", "dim_airline"),
        ("origin_airport_code", dim_airport, "airport_code", "dim_airport (origen)"),
        ("destination_airport_code", dim_airport, "airport_code", "dim_airport (destino)"),
        ("weather_key", dim_weather, "weather_key", "dim_weather"),
    ]
    for fact_col, dim, dim_col, nombre in relaciones:
        sin_match = fact.join(
            dim.select(F.col(dim_col).alias(fact_col)), fact_col, "left_anti"
        ).count()
        if sin_match > 0:
            raise ValueError(f"{sin_match} vuelos no encuentran su fila en {nombre}")
