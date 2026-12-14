"""Columnas de trazabilidad que Bronze agrega a todo lo que ingesta."""

import uuid
from datetime import datetime, timezone

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def new_batch_id() -> str:
    """Identificador único de una carga: todas las filas de la misma corrida lo comparten."""
    return str(uuid.uuid4())


def now_utc() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def add_ingestion_columns(df: DataFrame, batch_id: str, ingested_at: datetime | None = None) -> DataFrame:
    """Agrega `_ingested_at` (cuándo se cargó) y `_batch_id` (en qué corrida)."""
    ingested = F.lit(ingested_at) if ingested_at else F.current_timestamp()
    return df.withColumn("_ingested_at", ingested).withColumn("_batch_id", F.lit(batch_id))
