"""Airflow DAG: alternative orchestration for teams that run Airflow (e.g. Azure Managed Airflow / MWAA).

Two options in one file:
  * equipment_telemetry_databricks: triggers the Databricks job deployed by databricks.yml
    (Airflow orchestrates, Databricks computes)
  * equipment_telemetry_local: runs the local pandas pipeline, handy for demos without a cluster

Requires: apache-airflow>=2.7 and apache-airflow-providers-databricks (for the first DAG),
plus an Airflow connection `databricks_default` and a Variable `telemetry_job_id`.
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
}

with DAG(
    dag_id="equipment_telemetry_databricks",
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["telemetry", "databricks"],
) as dag_databricks:
    from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

    DatabricksRunNowOperator(
        task_id="run_telemetry_lakehouse_job",
        databricks_conn_id="databricks_default",
        job_id="{{ var.value.telemetry_job_id }}",
        job_parameters={"run_date": "{{ ds }}"},       # logical date -> backfills reprocess the right day
        execution_timeout=timedelta(hours=1),
    )


def _run_local(ds: str, **_):
    from telemetry_lakehouse.local_pipeline import run

    report = run(landing=Variable.get("telemetry_landing", "data/landing/telemetry"),
                 snapshot=Variable.get("telemetry_snapshot", "data/reference/equipment_master_v1.csv"),
                 effective_date=ds,
                 warehouse=Variable.get("telemetry_warehouse", "warehouse"))
    if report["status"] not in ("SUCCESS", "NO_NEW_DATA"):
        raise RuntimeError(report)
    return report


with DAG(
    dag_id="equipment_telemetry_local",
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"),
    schedule="0 * * * *",            # hourly: picks up whatever new files have landed
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["telemetry", "local"],
) as dag_local:
    PythonOperator(task_id="run_local_pipeline", python_callable=_run_local)
