# Interview notes: how to talk about this project

## 60-second pitch

"I built an end-to-end lakehouse for industrial equipment telemetry: pumps, compressors and turbines across
three sites, with minute-level sensor data. It's on Databricks with Delta Lake. Auto Loader ingests hourly
JSON files into bronze. Silver standardises units (one site sends Fahrenheit and psi), validates every reading,
quarantines bad rows with the reasons, deduplicates and MERGEs on equipment and timestamp. A data quality gate
stops the job if a batch is too dirty. Gold has hourly KPIs, anomaly detection using a rolling 24-hour z-score
plus rated-limit breaches, and a daily health score. The equipment master is SCD Type 2, so readings are checked
against the limits that were valid at the time. Everything is incremental and idempotent: I proved incremental
batches give exactly the same tables as a full load, and the pipeline detected both injected degradations about
40 minutes in, with no false alarms. It's deployed as a Databricks Workflow through an Asset Bundle, with tests in CI."

Be clear that it is a **personal project on synthetic data**. Interviewers respect that; they do not respect overclaiming.

## Questions you should expect, with answers

**Why bronze / silver / gold?** Bronze keeps raw data unchanged for audit and replay. Silver is the trusted, typed,
deduplicated layer every consumer can rely on. Gold is modelled for specific use cases: KPIs, alerts, health.

**How is it incremental?** Auto Loader's checkpoint records which files were ingested. Silver reads bronze as a stream
with `availableNow`, so each run processes only new rows. Gold hourly recomputes only the hours touched by new data,
which also handles late arrivals.

**How is it idempotent?** MERGE on `(equipment_id, event_ts)`; `replaceWhere` for date-sliced gold tables;
`txnAppId`/`txnVersion` so a retried foreachBatch cannot append quarantine rows twice. Tested: a re-run changes nothing,
and incremental batches equal a full load.

**How do you handle late data?** Late rows land in later files and still MERGE into silver on their event time; the hours
they belong to are recomputed in gold. Anomaly scoring uses a lookback window.

**Why quarantine instead of dropping?** You can see *why* data was rejected and which site or sensor causes it, fix the
source, and reprocess. Dropping silently hides problems.

**Why SCD2 for equipment?** After an overhaul a machine's rated vibration limit changes. Without history, old readings would
be judged against new limits. The point-in-time join picks the version valid on the reading's date.

**How does anomaly detection work and what did you learn?** Each reading is compared with that machine's previous
24 hours: z = (value − mean) / std, flagged if |z| > 4, plus breaches of the rated limits. Readings within 15 minutes are
merged into one event, and single blips are ignored. Learning: with a 1-hour baseline the detector adapted to the slow drift
and only fired when the machine recovered; a 24-hour baseline caught it within 34–45 minutes.

**How would you scale it?** Partition or cluster large tables by date and equipment (liquid clustering / Z-order),
compact small files (OPTIMIZE), move ingestion to streaming from Event Hubs/Kafka for real-time alerts, size compute
from data volume and the SLA.

**What would you do differently in production?** Real device schemas and a schema registry; Delta Live Tables expectations
or Great Expectations for DQ; alerts to on-call; secrets in Key Vault; CI/CD deploying the bundle to dev → prod;
an ML model for remaining useful life on top of the gold features.

## CV lines

**Industrial Equipment Telemetry Lakehouse** | Python, PySpark, Delta Lake, Databricks, Airflow | GitHub
- Built a medallion (bronze/silver/gold) pipeline for minute-level sensor data from pumps, compressors and turbines,
  with PySpark/Delta Lake jobs, Databricks notebooks and an Asset Bundle for a scheduled Workflow, plus an Airflow DAG.
- Implemented unit standardisation, rule-based validation with a quarantine table, MERGE-based deduplication,
  SCD Type 2 equipment history and a data quality gate; caught every injected data issue with exact counts.
- Detected equipment degradation with rolling 24-hour z-scores and rated-limit checks (2 of 2 episodes within
  45 minutes, zero false alarms); verified idempotency and incremental-equals-full-load with 17 pytest tests in CI.

If asked whether it ran on Databricks: say the results come from the local implementation of the same logic and the
Databricks version is packaged for deployment, unless you have since run it there. Honest and still impressive.
