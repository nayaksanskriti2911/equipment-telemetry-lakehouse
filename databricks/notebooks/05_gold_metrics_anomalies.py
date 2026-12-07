# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Gold: hourly KPIs, anomaly detection, daily equipment health
# MAGIC * `gold_equipment_hourly`: recomputes only the hours touched by newly ingested (including late) data, then MERGE
# MAGIC * `gold_anomaly_scores` / `gold_anomaly_events`: rolling 24 h z-scores + rated-limit breaches, collapsed into events
# MAGIC * `gold_equipment_daily_health`: completeness, anomaly minutes, health score
# MAGIC
# MAGIC Date-sliced tables are rewritten with `replaceWhere`, so re-runs and backfills are idempotent.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "telemetry")
dbutils.widgets.text("since_ts", "1970-01-01T00:00:00")
dbutils.widgets.text("run_date", "2026-12-03")
dbutils.widgets.text("lookback_days", "3")
db = f"{dbutils.widgets.get('catalog')}.{dbutils.widgets.get('schema')}"
spark.conf.set("spark.sql.session.timeZone", "UTC")

import os, sys
sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src")))
from telemetry_lakehouse.spark_jobs import refresh_gold_hourly, refresh_anomalies_and_health

refresh_gold_hourly(spark, f"{db}.silver_telemetry", f"{db}.gold_equipment_hourly", dbutils.widgets.get("since_ts"))
refresh_anomalies_and_health(spark, f"{db}.silver_telemetry", f"{db}.dim_equipment",
                             f"{db}.gold_anomaly_scores", f"{db}.gold_anomaly_events",
                             f"{db}.gold_equipment_daily_health",
                             run_date=dbutils.widgets.get("run_date"),
                             lookback_days=int(dbutils.widgets.get("lookback_days")))

# COMMAND ----------

# MAGIC %md ## Results

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {db}.gold_anomaly_events ORDER BY event_start"))

# COMMAND ----------

display(spark.sql(f"""
  SELECT equipment_id, event_date, anomaly_minutes, completeness_pct, health_score
  FROM {db}.gold_equipment_daily_health
  WHERE health_score < 90 ORDER BY health_score"""))

# COMMAND ----------

# Vibration trend for the equipment with the lowest health score (use the chart option in the cell output)
display(spark.sql(f"""
  SELECT h.hour_ts, h.equipment_id, h.avg_vibration_mm_s, h.max_vibration_mm_s, h.avg_temperature_c
  FROM {db}.gold_equipment_hourly h
  JOIN (SELECT equipment_id FROM {db}.gold_equipment_daily_health ORDER BY health_score LIMIT 1) w
    USING (equipment_id)
  ORDER BY h.hour_ts"""))

# COMMAND ----------

# MAGIC %md ## Delta features worth showing in an interview

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {db}.silver_telemetry"))          # audit trail of every write
# spark.sql(f"SELECT count(*) FROM {db}.silver_telemetry VERSION AS OF 1")  # time travel
# spark.sql(f"OPTIMIZE {db}.silver_telemetry ZORDER BY (equipment_id)")     # compaction + data skipping
