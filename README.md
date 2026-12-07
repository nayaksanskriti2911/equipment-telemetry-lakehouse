# Industrial Equipment Telemetry Lakehouse

An end-to-end data engineering project for **industrial equipment sensor data**: electric submersible
pumps, gas compressors and gas turbines across three sites. It ingests minute-level telemetry,
cleans and validates it, keeps equipment history with **SCD Type 2**, and produces
**predictive-maintenance-ready** gold tables: hourly KPIs, anomaly events and a daily health score.

The pipeline logic is implemented twice from one shared rulebook (`config.py`):
* **PySpark + Delta Lake for Databricks** (Auto Loader, MERGE, SCD2, Unity Catalog), packaged as notebooks and a
  **Databricks Asset Bundle** (scheduled Workflow), with an **Airflow** DAG and an **Azure** deployment guide;
* a **pandas implementation that runs anywhere**, which produced every result and chart below and is covered by 17 tests.

**Reproduce everything in one command:** `pip install -r requirements.txt && python scripts/make_report.py`

![Vibration of a pump during an injected degradation, with the first alert 45 minutes in](docs/images/vibration_alert.png)

```mermaid
flowchart LR
    G[IoT gateways<br/>hourly JSON files] --> L[(Landing zone<br/>UC Volume / ADLS Gen2)]
    M[Equipment master<br/>snapshots] --> D[dim_equipment<br/>SCD Type 2]
    L -->|Auto Loader| B[bronze_telemetry<br/>raw + lineage]
    B -->|standardise + validate| S[silver_telemetry<br/>MERGE on key]
    B -->|rejected rows + reasons| Q[silver_quarantine]
    D --> S
    S --> GATE{DQ gate}
    GATE --> H[gold_equipment_hourly]
    GATE --> A[gold_anomaly_scores<br/>gold_anomaly_events]
    GATE --> HE[gold_equipment_daily_health]
    H & A & HE --> BI[Dashboards / alerts / ML]
```

## What it does

| Layer | Table | Highlights |
|---|---|---|
| Bronze | `bronze_telemetry` | Auto Loader ingests each landing file exactly once (checkpointed); raw data kept with `_source_file`, `_ingested_at`, `_rescued_data` |
| Dimension | `dim_equipment` | SCD Type 2 (hash of tracked attributes, `valid_from` / `valid_to` / `is_current`, stable surrogate keys) |
| Silver | `silver_telemetry` | °F → °C and psi → bar, UTC timestamps, deduplicated on `(equipment_id, event_ts)`, Delta `MERGE` (latest wins) |
| Silver | `silver_quarantine` | Every rejected row with **all** reasons: missing fields, physically impossible values, unknown equipment, corrupt JSON |
| Gate | — | Job fails before gold is refreshed if > 5% of a run's records are rejected |
| Gold | `gold_equipment_hourly` | Hourly KPIs; recomputes **only the hours touched** by new or late data, then `MERGE` |
| Gold | `gold_anomaly_scores`, `gold_anomaly_events` | Rolling **24 h z-score** per machine (vibration, temperature) + rated-limit breaches using the **point-in-time** SCD2 version; readings collapsed into events (gaps-and-islands) |
| Gold | `gold_equipment_daily_health` | Data completeness, anomaly minutes and a health score per machine per day |

## Results on the sample data (3 days, 12 machines, 51,840 readings)

| Check | Result |
|---|---|
| Injected issues caught | 207 missing values, 103 impossible readings, 50 unknown-equipment rows, 155 duplicates, 10 corrupt lines: **all caught, exact counts** |
| Unit standardisation | Permian site (°F, psi) converted to °C, bar |
| Degradation episodes detected | **2 of 2**, alerts **34 and 45 minutes** after drift started, **0 false alarms** |
| Incremental vs full load | Processing files in 10-file batches (with late data) gives **identical** silver and gold tables |
| Idempotency | Re-running with no new data changes nothing |
| Tests | 17 pytest tests, run in CI |

<p float="left">
  <img src="docs/images/daily_health.png" width="48%" alt="Daily health score per machine: two machines drop to 43-44 on their degradation days"/>
  <img src="docs/images/data_quality.png" width="48%" alt="Data quality issues caught: missing pressure 207, duplicates 155, impossible values 103, unknown equipment 50, corrupt lines 10"/>
</p>

Result tables from this run are in [`results/`](results/): anomaly events, daily health, the SCD2 equipment
dimension (EQ-002 re-rated, EQ-007 moved site, EQ-013 commissioned), a quarantine sample and `run_summary.json`.

## Engineering decisions (and why)

- **Medallion layers**: bronze is immutable for audit and replay; silver is the trusted, typed, deduplicated
  source; gold is shaped for consumers.
- **Incremental everywhere**: Auto Loader checkpoints for files, `foreachBatch` streaming for bronze → silver,
  touched-hours recomputation for gold. Compute grows with new data, not with history.
- **Idempotent writes**: `MERGE` on natural keys, `replaceWhere` for date slices, `txnAppId`/`txnVersion` on the
  quarantine append inside `foreachBatch`. Retries and backfills never duplicate data.
- **Quarantine, don't drop**: bad rows are kept with reasons, so issues can be traced back to a site or sensor.
- **Data quality gate**: a dirty batch stops the job before gold tables change.
- **SCD2 + point-in-time joins**: rated limits change after overhauls; old readings are judged against the
  limits valid at the time.
- **One rulebook**: thresholds and rules live in `config.py`, shared by the Spark jobs and the local pipeline.
- **Anomaly baseline of 24 h**: a 1-hour baseline adapts to slow drift and only fired when the machine
  *recovered*; a 24 h baseline flags degradation within ~45 minutes (see `config.py`).

## Repository layout

```
src/telemetry_lakehouse/
  config.py          shared rules, thresholds, keys
  generator.py       synthetic telemetry with injected real-world problems
  transforms.py      pure pandas logic (standardise, validate, dedupe, SCD2, gold, anomalies)
  local_pipeline.py  incremental, idempotent, atomic local runner + DQ gate + detection evaluation
  spark_jobs.py      the same pipeline in PySpark + Delta for Databricks
databricks/notebooks/  00 setup/generate · 01 SCD2 · 02 bronze · 03 silver · 04 DQ gate · 05 gold
databricks.yml         Databricks Asset Bundle: scheduled Workflow with task dependencies and retries
orchestration/airflow/ DAGs: trigger the Databricks job, or run the local pipeline
tests/                 17 pytest tests (unit + end-to-end)
scripts/make_report.py reproduces results/ and docs/images/ in one command
results/               result tables from the sample run
docs/                  deployment guide (Databricks Free Edition, Azure) and interview notes
```

## Run it locally (no cluster needed)

```bash
pip install -r requirements.txt
python scripts/make_report.py          # data -> pipeline -> results/ + docs/images/
python -m pytest -q                    # 17 tests
```

Or step by step:

```bash
PYTHONPATH=src python -m telemetry_lakehouse.generator --out data --days 3
PYTHONPATH=src python -m telemetry_lakehouse.local_pipeline --landing data/landing/telemetry \
    --snapshot data/reference/equipment_master_v1.csv --effective-date 2026-12-01 --warehouse warehouse
```
Tables are written as CSV under `warehouse/`. Try `--max-files 10` repeatedly to watch incremental batches,
then apply `equipment_master_v2.csv` with `--effective-date 2026-12-03` to see SCD2 versions.

## Run it on Databricks

The Databricks notebooks and bundle are written to run on Databricks Free Edition or Azure Databricks.
See [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md): Databricks Free Edition (Git folder + notebooks, or
`databricks bundle deploy`), and the Azure setup (ADLS Gen2, Azure Databricks, Key Vault, ADF).

## Possible extensions

Streaming ingestion from Event Hubs / Kafka with Structured Streaming · Delta Live Tables expectations ·
liquid clustering on `equipment_id` · MLflow model for remaining-useful-life · Power BI / Databricks SQL dashboard.
