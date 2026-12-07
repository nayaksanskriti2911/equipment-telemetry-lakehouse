"""Databricks jobs: the same pipeline in PySpark + Delta Lake.

Layers (Unity Catalog, e.g. catalog `telemetry`, schema `lakehouse`):
    bronze_telemetry            raw JSON as received + lineage (Auto Loader, append-only)
    silver_telemetry            standardised, validated, deduplicated readings (MERGE on equipment_id, event_ts)
    silver_quarantine           rejected rows with every reason they failed
    dim_equipment               equipment master, SCD Type 2
    gold_equipment_hourly       hourly KPIs per equipment (incremental MERGE of touched hours)
    gold_anomaly_scores         per-reading rolling z-scores and limit breaches
    gold_anomaly_events         anomalous readings collapsed into events
    gold_equipment_daily_health completeness, anomaly minutes, health score per equipment per day

Rules and thresholds come from `config.py`, shared with the local pandas pipeline.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from . import config as cfg

RAW_SCHEMA = T.StructType([
    T.StructField("equipment_id", T.StringType()),
    T.StructField("site_id", T.StringType()),
    T.StructField("event_ts", T.StringType()),
    T.StructField("temperature", T.DoubleType()),
    T.StructField("temperature_unit", T.StringType()),
    T.StructField("pressure", T.DoubleType()),
    T.StructField("pressure_unit", T.StringType()),
    T.StructField("vibration_mm_s", T.DoubleType()),
    T.StructField("rpm", T.DoubleType()),
    T.StructField("flow_m3h", T.DoubleType()),
])


def _delta(spark: SparkSession, table: str):
    from delta.tables import DeltaTable  # available on Databricks runtimes
    return DeltaTable.forName(spark, table)


def _replace_slice(spark: SparkSession, df: DataFrame, table: str, condition: str,
                   partition_by: str | None = None) -> None:
    """Overwrite only the rows matching `condition` (Delta replaceWhere): re-runs and backfills
    of the same dates give the same result. Creates the table on first run."""
    writer = df.write.format("delta")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    if spark.catalog.tableExists(table):
        writer.mode("overwrite").option("replaceWhere", condition).saveAsTable(table)
    else:
        writer.saveAsTable(table)


# =============================================================================== bronze
def ingest_bronze(spark: SparkSession, landing_path: str, checkpoint_path: str, bronze_table: str) -> None:
    """Auto Loader: picks up only files it has not seen (tracked in the checkpoint), so re-runs are safe.
    Malformed lines keep their raw text in _rescued_data / produce nulls and are quarantined in silver."""
    stream = (spark.readStream.format("cloudFiles")
              .option("cloudFiles.format", "json")
              .option("rescuedDataColumn", "_rescued_data")
              .schema(RAW_SCHEMA)
              .load(landing_path)
              .withColumn("_source_file", F.col("_metadata.file_path"))
              .withColumn("_ingested_at", F.current_timestamp()))
    (stream.writeStream
           .option("checkpointLocation", checkpoint_path)
           .trigger(availableNow=True)            # process everything new, then stop (batch-style job)
           .toTable(bronze_table)
           .awaitTermination())


# =============================================================================== silver
def standardize(df: DataFrame) -> DataFrame:
    temp_c = F.when(F.upper("temperature_unit") == "F", (F.col("temperature") - 32) * 5 / 9) \
              .otherwise(F.col("temperature"))
    pres_bar = F.when(F.lower("pressure_unit") == "psi", F.col("pressure") * F.lit(cfg.PSI_TO_BAR)) \
                .otherwise(F.col("pressure"))
    return (df.withColumn("event_ts", F.to_timestamp("event_ts", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
              .withColumn("temperature_c", F.round(temp_c, 3))
              .withColumn("pressure_bar", F.round(pres_bar, 3))
              .drop("temperature", "temperature_unit", "pressure", "pressure_unit"))


def add_dq_reasons(df: DataFrame, known_equipment: DataFrame) -> DataFrame:
    """Adds `dq_reasons` (array of every failed rule). Empty array = valid row."""
    df = df.join(F.broadcast(known_equipment.select("equipment_id").withColumn("_known", F.lit(True))),
                 "equipment_id", "left")
    checks = [F.when(F.col(c).isNull(), F.lit(f"missing_{c}")) for c in cfg.REQUIRED_FIELDS]
    for c, (lo, hi) in cfg.PLAUSIBLE_RANGES.items():
        checks.append(F.when(F.col(c).isNull(), F.lit(f"missing_{c}")))
        checks.append(F.when(F.col(c).isNotNull() & ~F.col(c).between(lo, hi), F.lit(f"out_of_range_{c}")))
    checks.append(F.when(F.col("equipment_id").isNotNull() & F.col("_known").isNull(), F.lit("unknown_equipment")))
    return (df.withColumn("dq_reasons", F.filter(F.array(*checks), lambda x: x.isNotNull()))
              .drop("_known"))


def dedupe_latest(df: DataFrame) -> DataFrame:
    w = Window.partitionBy(*cfg.TELEMETRY_KEY).orderBy(F.col("_ingested_at").desc(), F.col("_source_file").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def process_silver_batch(spark: SparkSession, batch: DataFrame, silver_table: str,
                         quarantine_table: str, dim_table: str, batch_id: int | None = None) -> dict:
    """Standardise -> validate -> quarantine bad rows -> dedupe -> MERGE good rows into silver."""
    current_dim = spark.table(dim_table).filter("is_current")
    checked = add_dq_reasons(standardize(batch), current_dim).cache()
    bad = checked.filter(F.size("dq_reasons") > 0) \
                 .withColumn("dq_reasons", F.concat_ws(";", "dq_reasons"))
    good = dedupe_latest(checked.filter(F.size("dq_reasons") == 0).drop("dq_reasons", "_rescued_data"))

    # txnAppId/txnVersion make this append idempotent if Spark retries the same micro-batch.
    writer = bad.write.format("delta").mode("append").option("mergeSchema", "true")
    if batch_id is not None:
        writer = writer.option("txnAppId", f"quarantine::{quarantine_table}").option("txnVersion", batch_id)
    writer.saveAsTable(quarantine_table)

    if not spark.catalog.tableExists(silver_table):
        good.write.format("delta").saveAsTable(silver_table)
    else:
        (_delta(spark, silver_table).alias("t")
            .merge(good.alias("s"), "t.equipment_id = s.equipment_id AND t.event_ts = s.event_ts")
            .whenMatchedUpdateAll(condition="s._ingested_at >= t._ingested_at")
            .whenNotMatchedInsertAll()
            .execute())
    stats = {"received": checked.count(), "quarantined": bad.count(), "valid": good.count()}
    checked.unpersist()
    return stats


def run_silver(spark: SparkSession, bronze_table: str, silver_table: str, quarantine_table: str,
               dim_table: str, checkpoint_path: str) -> None:
    """Streams new bronze rows into silver with foreachBatch (exactly-once via the checkpoint)."""
    def _batch(batch_df: DataFrame, batch_id: int) -> None:
        process_silver_batch(batch_df.sparkSession, batch_df, silver_table, quarantine_table, dim_table, batch_id)

    (spark.readStream.table(bronze_table).writeStream
          .foreachBatch(_batch)
          .option("checkpointLocation", checkpoint_path)
          .trigger(availableNow=True)
          .start()
          .awaitTermination())


# =============================================================================== dimension (SCD2)
def apply_scd2(spark: SparkSession, snapshot: DataFrame, dim_table: str, effective_date: str) -> None:
    """Classic Delta SCD2 MERGE: changed rows are staged twice (once to close the old version,
    once with a NULL merge key so they are inserted as the new version)."""
    tracked = cfg.DIM_TRACKED_COLUMNS
    snap = snapshot.withColumn("row_hash", F.sha2(F.concat_ws("||", *[F.col(c).cast("string") for c in tracked]), 256))

    if not spark.catalog.tableExists(dim_table):
        w = Window.orderBy("equipment_id")
        (snap.withColumn("equipment_sk", F.row_number().over(w).cast("long"))
             .withColumn("valid_from", F.to_date(F.lit(effective_date)))
             .withColumn("valid_to", F.to_date(F.lit("9999-12-31")))
             .withColumn("is_current", F.lit(True))
             .write.format("delta").saveAsTable(dim_table))
        return

    current = spark.table(dim_table).filter("is_current")
    changed = (snap.alias("s").join(current.alias("c"), "equipment_id")
                   .filter("s.row_hash <> c.row_hash").select("s.*"))
    staged = (changed.withColumn("merge_key", F.lit(None).cast("string"))
                     .unionByName(snap.withColumn("merge_key", F.col("equipment_id"))))
    max_sk = spark.table(dim_table).agg(F.max("equipment_sk")).first()[0] or 0
    w = Window.orderBy("equipment_id")
    staged = staged.withColumn("new_sk", (F.row_number().over(w) + F.lit(max_sk)).cast("long"))

    insert_values = {c: f"s.{c}" for c in ["equipment_id", *tracked, "row_hash"]}
    insert_values.update({"equipment_sk": "s.new_sk", "valid_from": F.to_date(F.lit(effective_date)),
                          "valid_to": F.to_date(F.lit("9999-12-31")), "is_current": F.lit(True)})
    (_delta(spark, dim_table).alias("t")
        .merge(staged.alias("s"), "t.equipment_id = s.merge_key AND t.is_current = true")
        .whenMatchedUpdate(condition="t.row_hash <> s.row_hash",
                           set={"is_current": F.lit(False),
                                "valid_to": F.date_sub(F.to_date(F.lit(effective_date)), 1)})
        .whenNotMatchedInsert(values=insert_values)
        .execute())


# =============================================================================== gold
def refresh_gold_hourly(spark: SparkSession, silver_table: str, gold_table: str, since_ts: str) -> None:
    """Recompute only hours touched by data ingested since `since_ts` (late data included), then MERGE."""
    silver = spark.table(silver_table).withColumn("hour_ts", F.date_trunc("hour", "event_ts"))
    touched = silver.filter(F.col("_ingested_at") >= F.to_timestamp(F.lit(since_ts))) \
                    .select("equipment_id", "hour_ts").distinct()
    hourly = (silver.join(touched, ["equipment_id", "hour_ts"])
                    .groupBy("equipment_id", "hour_ts")
                    .agg(F.count("*").alias("readings"),
                         F.round(F.avg("temperature_c"), 3).alias("avg_temperature_c"),
                         F.round(F.max("temperature_c"), 3).alias("max_temperature_c"),
                         F.round(F.avg("pressure_bar"), 3).alias("avg_pressure_bar"),
                         F.round(F.avg("vibration_mm_s"), 3).alias("avg_vibration_mm_s"),
                         F.round(F.max("vibration_mm_s"), 3).alias("max_vibration_mm_s"),
                         F.round(F.stddev("vibration_mm_s"), 3).alias("std_vibration_mm_s"),
                         F.round(F.avg("rpm"), 3).alias("avg_rpm"),
                         F.round(F.avg("flow_m3h"), 3).alias("avg_flow_m3h")))
    if not spark.catalog.tableExists(gold_table):
        hourly.write.format("delta").saveAsTable(gold_table)
        return
    (_delta(spark, gold_table).alias("t")
        .merge(hourly.alias("s"), "t.equipment_id = s.equipment_id AND t.hour_ts = s.hour_ts")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())


def point_in_time_dim(readings: DataFrame, dim: DataFrame) -> DataFrame:
    d = dim.select("equipment_id", "equipment_sk", "equipment_type", "rated_max_temp_c",
                   "rated_max_vibration_mm_s", "valid_from", "valid_to")
    return (readings.join(F.broadcast(d), "equipment_id")
                    .filter(F.to_date("event_ts").between(F.col("valid_from"), F.col("valid_to")))
                    .drop("valid_from", "valid_to"))


def score_anomalies(silver: DataFrame, dim: DataFrame) -> DataFrame:
    """Rolling z-score against each machine's previous 24 h of readings, plus rated-limit breaches."""
    w = Window.partitionBy("equipment_id").orderBy("event_ts").rowsBetween(-cfg.ROLLING_BASELINE_READINGS, -1)
    df = point_in_time_dim(silver, dim)
    flag = F.lit(False)
    for sig in cfg.ANOMALY_SIGNALS:
        mean, std, n = F.avg(sig).over(w), F.stddev(sig).over(w), F.count(sig).over(w)
        std = F.greatest(std, F.lit(cfg.MIN_STD[sig]))
        z = F.when(n >= cfg.MIN_BASELINE_READINGS, (F.col(sig) - mean) / std)
        df = df.withColumn(f"{sig}_z", F.round(z, 2))
        flag = flag | (F.abs(F.col(f"{sig}_z")) > cfg.Z_SCORE_THRESHOLD)
    breach = (F.col("vibration_mm_s") > F.col("rated_max_vibration_mm_s")) | \
             (F.col("temperature_c") > F.col("rated_max_temp_c"))
    return df.withColumn("limit_breach", breach).withColumn("is_anomaly", F.coalesce(flag, F.lit(False)) | breach)


def build_events(scored: DataFrame) -> DataFrame:
    """Gaps-and-islands: a new event starts when the gap since the previous anomalous reading > tolerance."""
    a = scored.filter("is_anomaly")
    w = Window.partitionBy("equipment_id").orderBy("event_ts")
    gap_min = (F.col("event_ts").cast("long") - F.lag("event_ts").over(w).cast("long")) / 60
    a = a.withColumn("_new", F.when(gap_min.isNull() | (gap_min > cfg.EVENT_GAP_MINUTES), 1).otherwise(0)) \
         .withColumn("event_no", F.sum("_new").over(w.rowsBetween(Window.unboundedPreceding, 0)))
    return (a.groupBy("equipment_id", "event_no")
             .agg(F.min("event_ts").alias("event_start"), F.max("event_ts").alias("event_end"),
                  F.count("*").alias("anomalous_readings"),
                  F.max("vibration_mm_s").alias("peak_vibration_mm_s"),
                  F.max("temperature_c").alias("peak_temperature_c"),
                  F.max(F.col("limit_breach").cast("int")).cast("boolean").alias("limit_breach"))
             .filter(F.col("anomalous_readings") >= cfg.MIN_EVENT_READINGS)
             .drop("event_no"))


def refresh_anomalies_and_health(spark: SparkSession, silver_table: str, dim_table: str,
                                 scores_table: str, events_table: str, health_table: str,
                                 run_date: str, lookback_days: int = 2) -> None:
    """Score the last `lookback_days` (with one extra day for the rolling baseline) and overwrite
    exactly those days in the gold tables (replaceWhere = idempotent re-runs and backfills)."""
    start = F.date_sub(F.to_date(F.lit(run_date)), lookback_days - 1)
    history_start = F.date_sub(start, 1)
    silver = spark.table(silver_table).filter(F.to_date("event_ts").between(history_start, F.to_date(F.lit(run_date))))
    scored = score_anomalies(silver, spark.table(dim_table)).filter(F.to_date("event_ts") >= start) \
        .withColumn("event_date", F.to_date("event_ts"))
    window_sql = (f"event_date >= date_sub(DATE'{run_date}', {lookback_days - 1}) "
                  f"AND event_date <= DATE'{run_date}'")

    scores = scored.select("equipment_id", "equipment_sk", "event_ts", "event_date", *cfg.ANOMALY_SIGNALS,
                           *[f"{s}_z" for s in cfg.ANOMALY_SIGNALS], "limit_breach", "is_anomaly")
    _replace_slice(spark, scores, scores_table, window_sql, partition_by="event_date")

    events = build_events(scored).withColumn("event_date", F.to_date("event_start"))
    _replace_slice(spark, events, events_table, window_sql)

    health = (scored.groupBy("equipment_id", "event_date")
                    .agg(F.count("*").alias("readings"),
                         F.max("vibration_mm_s").alias("max_vibration_mm_s"),
                         F.round(F.avg("temperature_c"), 3).alias("avg_temperature_c"),
                         F.sum(F.col("is_anomaly").cast("int")).alias("anomaly_minutes"))
                    .withColumn("completeness_pct", F.round(F.least(F.lit(100.0), 100 * F.col("readings") / 1440), 2))
                    .withColumn("health_score", F.round(F.greatest(F.lit(0.0),
                                100 - 0.5 * F.col("anomaly_minutes") - 0.5 * (100 - F.col("completeness_pct"))), 1)))
    _replace_slice(spark, health, health_table, window_sql)


# =============================================================================== data quality gate
def dq_gate(spark: SparkSession, bronze_table: str, quarantine_table: str, since_ts: str) -> dict:
    """Fail the job if more than MAX_QUARANTINE_RATE of the records ingested since `since_ts` were rejected."""
    received = spark.table(bronze_table).filter(F.col("_ingested_at") >= F.to_timestamp(F.lit(since_ts))).count()
    rejected = spark.table(quarantine_table).filter(F.col("_ingested_at") >= F.to_timestamp(F.lit(since_ts))).count()
    rate = rejected / received if received else 0.0
    result = {"received": received, "quarantined": rejected, "quarantine_rate": round(rate, 4)}
    if rate > cfg.MAX_QUARANTINE_RATE:
        raise RuntimeError(f"Data quality gate failed: {result}")
    return result
