"""Dimensión fecha del modelo estrella (Gold A).

Grano: una fila por día del rango procesado. Clave: date_key (AAAAMMDD).
Origen: calendario generado + silver.holidays (feriados de EE.UU.).
"""

from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from flights.common.quality import check_table

MONTH_NAMES = [
    "Enero", "Febrero", "Marzo", "Abril", "Mayo", "Junio",
    "Julio", "Agosto", "Septiembre", "Octubre", "Noviembre", "Diciembre",
]
DAY_NAMES = ["Lunes", "Martes", "Miércoles", "Jueves", "Viernes", "Sábado", "Domingo"]

DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  date_key INT NOT NULL COMMENT 'Fecha en formato AAAAMMDD (ej. 20150704). Clave primaria.',
  full_date DATE NOT NULL COMMENT 'Fecha.',
  year INT NOT NULL COMMENT 'Año.',
  quarter INT NOT NULL COMMENT 'Trimestre (1 a 4).',
  month INT NOT NULL COMMENT 'Mes (1 a 12).',
  month_name STRING NOT NULL COMMENT 'Nombre del mes.',
  day INT NOT NULL COMMENT 'Día del mes.',
  day_of_week INT NOT NULL COMMENT 'Día de la semana: 1 = lunes, 7 = domingo (igual que DAY_OF_WEEK en los vuelos).',
  day_name STRING NOT NULL COMMENT 'Nombre del día de la semana.',
  week_of_year INT NOT NULL COMMENT 'Semana del año (ISO 8601).',
  is_weekend BOOLEAN NOT NULL COMMENT 'True si es sábado o domingo.',
  is_holiday BOOLEAN NOT NULL COMMENT 'True si es feriado en EE.UU. (federal o de algunos estados).',
  holiday_name STRING COMMENT 'Nombre del feriado. Si hay más de uno ese día, separados por " / ". Nulo si no es feriado.',
  is_national_holiday BOOLEAN NOT NULL COMMENT 'True si es feriado público en todo el país.',
  CONSTRAINT pk_dim_date PRIMARY KEY (date_key)
)
COMMENT 'Dimensión fecha: una fila por día del rango procesado, con los feriados de EE.UU. Origen: calendario generado y silver.holidays.'
"""


def date_key(d: Column) -> Column:
    """Convierte una fecha en la clave de dim_date (AAAAMMDD). La usa también fact_flights."""
    return F.year(d) * 10000 + F.month(d) * 100 + F.dayofmonth(d)


def holidays_by_date(holidays: DataFrame) -> DataFrame:
    """Deja una fila por fecha: si dos feriados caen el mismo día, junta sus nombres."""
    return holidays.groupBy("holiday_date").agg(
        F.concat_ws(" / ", F.array_sort(F.collect_set("holiday_name"))).alias("holiday_name"),
        F.expr("bool_or(coalesce(is_national_public_holiday, false))").alias("is_national_holiday"),
    )


def build_dim_date(spark: SparkSession, start_date: str, end_date: str, holidays: DataFrame) -> DataFrame:
    """Genera un día por fila entre start_date y end_date (incluidos) y le agrega los feriados."""
    dates = spark.range(1).select(
        F.explode(
            F.sequence(F.lit(start_date).cast("date"), F.lit(end_date).cast("date"))
        ).alias("full_date")
    )

    d = F.col("full_date")
    weekday = F.expr("weekday(full_date)")  # 0 = lunes ... 6 = domingo

    return dates.join(
        holidays_by_date(holidays), d == F.col("holiday_date"), "left"
    ).select(
        date_key(d).alias("date_key"),
        d,
        F.year(d).alias("year"),
        F.quarter(d).alias("quarter"),
        F.month(d).alias("month"),
        F.element_at(F.array(*[F.lit(m) for m in MONTH_NAMES]), F.month(d)).alias("month_name"),
        F.dayofmonth(d).alias("day"),
        (weekday + 1).alias("day_of_week"),
        F.element_at(F.array(*[F.lit(n) for n in DAY_NAMES]), weekday + 1).alias("day_name"),
        F.weekofyear(d).alias("week_of_year"),
        (weekday >= 5).alias("is_weekend"),
        F.col("holiday_date").isNotNull().alias("is_holiday"),
        F.col("holiday_name"),
        F.coalesce("is_national_holiday", F.lit(False)).alias("is_national_holiday"),
    )


def check_dim_date(dim: DataFrame, start_date: str, end_date: str, holidays: DataFrame) -> None:
    """Corta la ejecución si falta o sobra algún día, o si algún feriado del rango no quedó marcado."""
    check_table(dim, "dim_date", key=["date_key"], required=["date_key", "full_date"])

    dias_esperados = (date.fromisoformat(end_date) - date.fromisoformat(start_date)).days + 1
    dias = dim.count()
    if dias != dias_esperados:
        raise ValueError(f"dim_date tiene {dias} días y el rango tiene {dias_esperados}")

    feriados_esperados = (
        holidays.filter(F.col("holiday_date").between(start_date, end_date))
        .select("holiday_date").distinct().count()
    )
    feriados = dim.filter(F.col("is_holiday")).count()
    if feriados != feriados_esperados:
        raise ValueError(
            f"dim_date marca {feriados} feriados y silver.holidays tiene {feriados_esperados} en el rango"
        )
