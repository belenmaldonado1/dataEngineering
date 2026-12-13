# Databricks notebook source
# MAGIC %md
# MAGIC # Gold · dim_airline
# MAGIC Punto de entrada delgado: lee el parámetro, arma la dimensión con
# MAGIC `flights.gold.dim_airline`, la valida y la guarda. Re-ejecutable: reemplaza los datos sin duplicar.

# COMMAND ----------

dbutils.widgets.text("catalog", "g4-flights")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))

from flights.gold.dim_airline import COLUMNS, DDL, build_dim_airline, check_dim_airline

# COMMAND ----------

table = f"`{catalog}`.gold.dim_airline"

dim = build_dim_airline(spark.table(f"`{catalog}`.silver.airlines"))
check_dim_airline(dim)

# COMMAND ----------

spark.sql(DDL.format(table=table))

dim.createOrReplaceTempView("dim_airline_new")
spark.sql(f"INSERT OVERWRITE {table} SELECT {', '.join(COLUMNS)} FROM dim_airline_new")

# COMMAND ----------

display(spark.sql(f"""
  SELECT COUNT(*) AS filas, COUNT(DISTINCT airline_code) AS codigos_unicos
  FROM {table}
"""))
