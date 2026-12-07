# Deployment guide

## Option A: Databricks Free Edition (no cost), the quickest path

1. Sign up for **Databricks Free Edition** and open your workspace.
2. Push this project to your GitHub account, then in Databricks: **Workspace → Create → Git folder** and paste the repo URL.
3. Open `databricks/notebooks/00_setup_and_generate_data.py` and click **Run all**.
   It creates schema `workspace.telemetry`, a volume `raw`, and writes sample data into `/Volumes/workspace/telemetry/raw/`.
4. Run the notebooks in order: `01` (SCD2, v1 snapshot) → `02` (bronze) → `03` (silver) → `04` (DQ gate) → `05` (gold).
5. Try the interesting parts:
   * Re-run `01` with `snapshot = equipment_master_v2.csv`, `effective_date = 2026-12-03`: see SCD2 history.
   * Re-run `00` with `start_date = 2026-12-04`, then `02` → `05`: only the new files are processed.
   * Re-run `02` → `05` without new data: tables do not change (idempotent).
   * In `05`, chart the vibration trend of the lowest-health machine; run `DESCRIBE HISTORY` and a `VERSION AS OF` query.
6. Schedule it: **Workflows → Create job** with the five notebooks as tasks (dependencies in the same order),
   or deploy the bundle (below). Take screenshots of the job graph and a successful run for your portfolio.

### Deploy as code with the Asset Bundle

```bash
pip install databricks-cli          # or follow the official CLI install guide
databricks auth login --host <your-workspace-url>
databricks bundle validate
databricks bundle deploy            # creates the job "equipment-telemetry-daily" (paused schedule)
databricks bundle run equipment_telemetry_daily
```

> Note: on the first deploy, check the notebook import path and the job parameters in the UI.
> The Spark code in `spark_jobs.py` is written for Databricks runtimes (Delta, Auto Loader, Unity Catalog);
> it cannot run on plain local PySpark without Delta.

## Option B: Azure

| Need | Azure service | How it maps |
|---|---|---|
| Device data in | IoT Hub / Event Hubs (Capture) | Writes JSON/Avro files to ADLS Gen2, or stream directly |
| Landing + lake storage | **ADLS Gen2** | Replace the UC volume path with an **external location** `abfss://landing@<account>.dfs.core.windows.net/telemetry` |
| Compute + tables | **Azure Databricks** + Unity Catalog | Same notebooks and bundle; managed Delta tables in a UC catalog |
| Secrets | **Azure Key Vault** | Key Vault-backed secret scope; access storage with a managed identity / service principal (no keys in code) |
| Orchestration | Databricks Workflows, or **Azure Data Factory** | ADF pipeline with a Databricks Job activity, triggered on schedule or by storage events |
| Serving | Databricks SQL warehouse → **Power BI** | Gold tables power the equipment-health dashboard |
| Monitoring | Azure Monitor / job alerts | Failure emails, run durations, DQ gate failures |

Steps:
1. Create a storage account (hierarchical namespace on) with containers `landing` and `lake`.
2. In Azure Databricks: create a **storage credential** (access connector managed identity) and **external locations**.
3. Point `landing_path` in notebook `02` at the `abfss://` landing path; keep tables in Unity Catalog.
4. Deploy the bundle, or create the job, then trigger it from ADF if your team standardises on ADF.

## Option C: Airflow

`orchestration/airflow/dags/equipment_telemetry_dag.py` has:
* `equipment_telemetry_databricks`: `DatabricksRunNowOperator` triggers the deployed job with the logical date (`{{ ds }}`)
  as `run_date`, so backfills reprocess the right day;
* `equipment_telemetry_local`: runs the local pipeline hourly, useful for a demo on a laptop.
