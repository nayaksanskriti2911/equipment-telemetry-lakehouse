# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze: Auto Loader ingestion
# MAGIC Incrementally ingests new JSON files from the landing zone into `bronze_telemetry`.
# MAGIC The checkpoint remembers which files were loaded, so each file is ingested exactly once.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "telemetry")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
db, base = f"{catalog}.{schema}", f"/Volumes/{catalog}/{schema}/raw"
spark.conf.set("spark.sql.session.timeZone", "UTC")

import os, sys
sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src")))
from telemetry_lakehouse.spark_jobs import ingest_bronze

ingest_bronze(spark,
              landing_path=f"{base}/landing/telemetry",
              checkpoint_path=f"{base}/_checkpoints/bronze_telemetry",
              bronze_table=f"{db}.bronze_telemetry")

# COMMAND ----------

display(spark.sql(f"""
  SELECT count(*) AS rows, count(DISTINCT _source_file) AS files,
         sum(CASE WHEN _rescued_data IS NOT NULL THEN 1 ELSE 0 END) AS rescued_rows
  FROM {db}.bronze_telemetry"""))
