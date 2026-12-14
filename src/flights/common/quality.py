"""Controles de calidad que comparten todas las tablas.

Hay dos formas de usarlos:

- `check_table`: corta la ejecución si algo está mal (la usa Gold).
- `Check` + `run_checks`: cada control se registra en la tabla de resultados
  de calidad, pase o no pase, y recién después se corta la ejecución si falló
  alguno grave (la usa Silver). Así queda evidencia de cada corrida.
"""

from dataclasses import dataclass
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

ERROR = "error"      # si falla, la tabla no se guarda
WARNING = "warning"  # si falla, se registra pero la carga sigue


def check_table(df: DataFrame, name: str, key: list[str], required: list[str]) -> None:
    """Corta la ejecución si la tabla está vacía, tiene nulos en columnas
    obligatorias o tiene la clave repetida."""
    aggs = [F.count("*").alias("_filas"), F.countDistinct(*key).alias("_claves")]
    aggs += [F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in required]
    stats = df.agg(*aggs).first().asDict()

    if stats["_filas"] == 0:
        raise ValueError(f"{name} está vacía")

    nulos = {c: stats[c] for c in required if stats[c] > 0}
    if nulos:
        raise ValueError(f"{name} tiene nulos en columnas obligatorias: {nulos}")

    if stats["_claves"] != stats["_filas"]:
        raise ValueError(f"{name} tiene claves duplicadas en {key}")


@dataclass
class Check:
    """Un control: qué se midió, qué valor se obtuvo y cuál se esperaba."""

    name: str
    description: str
    observed: int
    expected: int = 0
    severity: str = ERROR

    @property
    def passed(self) -> bool:
        return self.observed == self.expected


def basic_checks(df: DataFrame, key: list[str], required: list[str]) -> list[Check]:
    """Controles que lleva toda tabla: no vacía, sin nulos ni vacíos en las
    columnas obligatorias y sin claves repetidas. Se calculan en una sola pasada."""
    def empty(c: str):
        col = F.col(c)
        return col.isNull() | (F.trim(col.cast("string")) == "")

    aggs = [F.count("*").alias("_filas"), F.countDistinct(*key).alias("_claves")]
    aggs += [F.count(F.when(empty(c), 1)).alias(c) for c in required]
    stats = df.agg(*aggs).first().asDict()

    checks = [
        Check("tabla_no_vacia", "La tabla tiene al menos una fila", int(stats["_filas"] > 0), 1),
        Check(
            "clave_unica",
            f"Filas con la clave {', '.join(key)} repetida",
            stats["_filas"] - stats["_claves"],
        ),
    ]
    checks += [
        Check(f"sin_nulos_{c}", f"Filas con {c} nulo o vacío", stats[c]) for c in required
    ]
    return checks


QUALITY_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  run_id STRING NOT NULL COMMENT 'Identificador de la corrida: todos los controles de una misma carga lo comparten.',
  checked_at TIMESTAMP NOT NULL COMMENT 'Momento del control (UTC).',
  layer STRING NOT NULL COMMENT 'Capa de la tabla controlada (silver).',
  table_name STRING NOT NULL COMMENT 'Tabla controlada.',
  check_name STRING NOT NULL COMMENT 'Nombre corto del control.',
  description STRING NOT NULL COMMENT 'Qué mide el control.',
  observed BIGINT NOT NULL COMMENT 'Valor obtenido.',
  expected BIGINT NOT NULL COMMENT 'Valor esperado para que el control pase.',
  passed BOOLEAN NOT NULL COMMENT 'true si observed = expected.',
  severity STRING NOT NULL COMMENT 'error: si falla, la tabla no se guarda. warning: se registra y la carga sigue.'
)
COMMENT 'Resultados de los controles de calidad de cada carga. Se agregan filas en cada corrida (historial); para ver la última, filtrar por el run_id más reciente de cada tabla.'
"""


def checks_dataframe(
    spark: SparkSession, checks: list[Check], layer: str, table_name: str, run_id: str
) -> DataFrame:
    """Los controles como tabla, con el formato de la tabla de resultados."""
    checked_at = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = [
        (run_id, checked_at, layer, table_name, c.name, c.description,
         int(c.observed), int(c.expected), c.passed, c.severity)
        for c in checks
    ]
    schema = (
        "run_id string, checked_at timestamp, layer string, table_name string, "
        "check_name string, description string, observed long, expected long, "
        "passed boolean, severity string"
    )
    return spark.createDataFrame(rows, schema)


def failed_errors(checks: list[Check]) -> list[Check]:
    """Controles graves que no pasaron."""
    return [c for c in checks if c.severity == ERROR and not c.passed]


def enforce(checks: list[Check], table_name: str) -> None:
    """Corta la ejecución si falló algún control grave."""
    failed = failed_errors(checks)
    if failed:
        detail = "; ".join(f"{c.name}: obtenido {c.observed}, esperado {c.expected}" for c in failed)
        raise ValueError(f"{table_name} no pasó los controles de calidad: {detail}")


def run_checks(
    spark: SparkSession,
    checks: list[Check],
    results_table: str,
    layer: str,
    table_name: str,
    run_id: str,
) -> DataFrame:
    """Guarda los resultados (pasen o no) y después corta si falló alguno grave.
    Devuelve los resultados para mostrarlos en el notebook."""
    spark.sql(QUALITY_DDL.format(table=results_table))
    results = checks_dataframe(spark, checks, layer, table_name, run_id)
    results.write.mode("append").saveAsTable(results_table)
    enforce(checks, table_name)
    return results
