# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver: standardise, validate, quarantine, dedupe, MERGE
# MAGIC Streams new bronze rows (foreachBatch) through the data quality rules in `config.py`:
# MAGIC Fahrenheit/psi converted to °C/bar, required fields, physical ranges, unknown equipment.
# MAGIC Bad rows go to `silver_quarantine` with their reasons; good rows are deduplicated and
# MAGIC MERGEd into `silver_telemetry` on (equipment_id, event_ts).

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "telemetry")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
db, base = f"{catalog}.{schema}", f"/Volumes/{catalog}/{schema}/raw"
spark.conf.set("spark.sql.session.timeZone", "UTC")

import os, sys
sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src")))
from telemetry_lakehouse.spark_jobs import run_silver

run_silver(spark,
           bronze_table=f"{db}.bronze_telemetry",
           silver_table=f"{db}.silver_telemetry",
           quarantine_table=f"{db}.silver_quarantine",
           dim_table=f"{db}.dim_equipment",
           checkpoint_path=f"{base}/_checkpoints/silver_telemetry")

# COMMAND ----------

display(spark.sql(f"""
  SELECT reason, count(*) AS rows
  FROM (SELECT explode(split(dq_reasons, ';')) AS reason FROM {db}.silver_quarantine)
  GROUP BY reason ORDER BY rows DESC"""))
display(spark.sql(f"SELECT count(*) AS silver_rows FROM {db}.silver_telemetry"))
