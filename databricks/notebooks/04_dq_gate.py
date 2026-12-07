# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Data quality gate
# MAGIC Fails the job (so gold tables are NOT refreshed) if too many records from this run were rejected.
# MAGIC `since_ts` is the job start time, passed in by the workflow.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "telemetry")
dbutils.widgets.text("since_ts", "1970-01-01T00:00:00")
db = f"{dbutils.widgets.get('catalog')}.{dbutils.widgets.get('schema')}"

import os, sys
sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src")))
from telemetry_lakehouse.spark_jobs import dq_gate

result = dq_gate(spark, f"{db}.bronze_telemetry", f"{db}.silver_quarantine", dbutils.widgets.get("since_ts"))
print(result)
