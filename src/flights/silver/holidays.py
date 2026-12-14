"""Silver: feriados de EE.UU., una fila por feriado (puede haber dos el mismo día).

Origen: bronze.holidays_raw (JSON de Nager.Date).
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from flights.common.quality import Check

COMMENT = (
    "Feriados de EE.UU. (Nager.Date): una fila por feriado; puede haber dos en la misma fecha. "
    "is_national_public_holiday marca los feriados públicos de todo el país. Origen: bronze.holidays_raw."
)

JSON_SCHEMA = """
ARRAY<STRUCT<
  date: STRING, localName: STRING, name: STRING, countryCode: STRING,
  fixed: BOOLEAN, global: BOOLEAN, counties: ARRAY<STRING>,
  launchYear: INT, types: ARRAY<STRING>
>>
"""


def parse_holidays(bronze: DataFrame) -> DataFrame:
    """Interpreta el JSON de cada año. Si no se puede leer, `holidays_data` queda nulo."""
    return bronze.withColumn("holidays_data", F.from_json("raw_json", JSON_SCHEMA))


def build_silver_holidays(parsed: DataFrame) -> DataFrame:
    """Una fila por feriado, con nombres de columna claros y la marca de feriado
    público nacional (global en todo el país y de tipo Public)."""
    h = parsed.withColumn("holiday", F.explode("holidays_data")).drop("holidays_data")
    silver = h.select(
        F.expr("try_cast(holiday.date AS DATE)").alias("holiday_date"),
        F.trim("holiday.name").alias("holiday_name"),
        F.trim("holiday.localName").alias("holiday_local_name"),
        F.upper(F.trim("holiday.countryCode")).alias("country_code"),
        F.col("holiday.fixed").alias("is_fixed"),
        F.col("holiday.global").alias("is_national"),
        F.col("holiday.counties").alias("counties"),
        F.col("holiday.types").alias("holiday_types"),
        F.col("holiday.launchYear").alias("launch_year"),
        "year",
        "request_url",
        "_ingested_at",
        "_batch_id",
    )
    return silver.withColumn(
        "is_national_public_holiday",
        F.col("is_national") & F.coalesce(F.array_contains("holiday_types", "Public"), F.lit(False)),
    )


def holidays_checks(parsed: DataFrame, silver: DataFrame, start_date: str, end_date: str) -> list[Check]:
    invalid_json = parsed.filter(
        F.col("holidays_data").isNull() | (F.size("holidays_data") <= 0)
    ).count()
    expected_rows = parsed.select(F.sum(F.size("holidays_data"))).first()[0] or 0

    stats = silver.agg(
        F.count("*").alias("filas"),
        F.count(
            F.when(
                F.col("holiday_date").isNull()
                | F.col("holiday_name").isNull()
                | (F.col("holiday_name") == "")
                | F.col("country_code").isNull()
                | (F.col("country_code") != "US")
                | F.col("is_national").isNull(),
                1,
            )
        ).alias("invalidos"),
        F.count(F.when(~F.col("holiday_date").between(start_date, end_date), 1)).alias("fuera"),
    ).first()
    duplicated = (
        silver.groupBy("holiday_date", "holiday_name", "counties").count().filter("count > 1").count()
    )
    return [
        Check("json_valido", "Años cuya respuesta no se pudo leer o vino vacía", invalid_json),
        Check("tabla_no_vacia", "La tabla tiene al menos una fila", int(stats["filas"] > 0), 1),
        Check("filas_iguales_al_json", "Feriados en Silver menos feriados en el JSON", stats["filas"] - expected_rows),
        Check("campos_obligatorios", "Feriados sin fecha, nombre, país US o alcance", stats["invalidos"]),
        Check("dentro_del_periodo", f"Feriados fuera de {start_date} a {end_date}", stats["fuera"]),
        Check("sin_duplicados", "Feriados repetidos (misma fecha, nombre y estados)", duplicated),
    ]
