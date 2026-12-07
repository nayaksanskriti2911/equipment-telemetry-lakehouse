# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup and generate sample telemetry
# MAGIC Creates the schema and a Unity Catalog volume, then writes synthetic equipment telemetry
# MAGIC (hourly JSON-lines files) and equipment master snapshots into the volume's landing zone.
# MAGIC Run once (or again with a new `start_date` to simulate more days arriving).

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "telemetry")
dbutils.widgets.text("start_date", "2026-12-01")
dbutils.widgets.text("days", "3")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.raw")
base = f"/Volumes/{catalog}/{schema}/raw"
print("Volume path:", base)

# COMMAND ----------

import os, sys
sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src")))
from telemetry_lakehouse.generator import generate

stats = generate(out_dir=base, start=dbutils.widgets.get("start_date"), days=int(dbutils.widgets.get("days")))
stats

# COMMAND ----------

display(dbutils.fs.ls(f"{base}/landing/telemetry"))
display(spark.read.csv(f"{base}/reference/equipment_master_v1.csv", header=True))
