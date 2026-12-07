# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Equipment dimension (SCD Type 2)
# MAGIC Applies an equipment-master snapshot to `dim_equipment`. Changed attributes close the current
# MAGIC row and insert a new version; unchanged equipment is untouched, so re-running is safe.
# MAGIC
# MAGIC Try it: run with `snapshot = equipment_master_v1.csv`, `effective_date = 2026-12-01`,
# MAGIC then with `equipment_master_v2.csv`, `2026-12-03` and query the history below.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "telemetry")
dbutils.widgets.text("snapshot", "equipment_master_v1.csv")
dbutils.widgets.text("effective_date", "2026-12-01")

catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
db = f"{catalog}.{schema}"

import os, sys
sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src")))
from pyspark.sql import functions as F
from telemetry_lakehouse.spark_jobs import apply_scd2

snapshot = (spark.read.csv(f"/Volumes/{catalog}/{schema}/raw/reference/{dbutils.widgets.get('snapshot')}",
                           header=True, inferSchema=True))
apply_scd2(spark, snapshot, f"{db}.dim_equipment", dbutils.widgets.get("effective_date"))

# COMMAND ----------

display(spark.sql(f"""
  SELECT equipment_sk, equipment_id, site_id, rated_max_vibration_mm_s, valid_from, valid_to, is_current
  FROM {db}.dim_equipment ORDER BY equipment_id, valid_from"""))
