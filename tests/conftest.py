import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    # En Databricks devuelve la sesión existente; en una PC, una sesión local.
    return SparkSession.builder.getOrCreate()
