"""
### batch_pipeline: the batch layer, end to end (test T14)

Landing files (NiFi) -> Bronze -> Silver -> **quality gate (Great Expectations)**
-> Gold (Spark SQL) -> MLlib training (MLflow) -> PostgreSQL warehouse.

Every Spark task runs in the Spark image through the job runner, one at a
time (pool `spark`, 1 slot). Every job is idempotent, so a task can be retried
or the whole DAG re-run safely.

The streaming path (Kafka -> Structured Streaming -> Delta) does NOT depend on
this DAG: Airflow orchestrates batch work, it is not the streaming engine.

Triggered manually (the 2000-2020 history does not change every day):
`airflow dags trigger batch_pipeline` or the Trigger button.
"""
from __future__ import annotations

import os
from datetime import datetime

import requests
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.task_group import TaskGroup

from common.spark_job import DEFAULT_ARGS, SparkJobOperator

MODEL_NAME, MODEL_ALIAS = "state_flip_classifier", "current"


def check_mlflow_model(**_):
    """log_mlflow: the training job logged to MLflow; verify what the registry now serves."""
    base = os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000").rstrip("/")
    r = requests.get(f"{base}/api/2.0/mlflow/registered-models/alias",
                     params={"name": MODEL_NAME, "alias": MODEL_ALIAS}, timeout=30)
    if r.status_code != 200:
        raise AirflowException(f"no model {MODEL_NAME}@{MODEL_ALIAS} in MLflow: HTTP {r.status_code} {r.text[:200]}")
    version = r.json()["model_version"]
    run = requests.get(f"{base}/api/2.0/mlflow/runs/get", params={"run_id": version["run_id"]}, timeout=30).json()
    metrics = {m["key"]: m["value"] for m in run["run"]["data"].get("metrics", [])}
    summary = {"model": MODEL_NAME, "version": version["version"], "mlflow_run_id": version["run_id"],
               "test_auc": metrics.get("test_auc"), "test_f1_flip": metrics.get("test_f1_flip"),
               "baseline_close_margin_f1": metrics.get("baseline_close_prev_margin_lt_5_f1_flip")}
    print(f"MLflow registry: {summary}")
    return summary            # visible in XCom


def check_warehouse(**_):
    """T15 evidence, read with the READ-ONLY role (connection elections_dw_ro)."""
    hook = PostgresHook(postgres_conn_id="elections_dw_ro")
    rows = dict(hook.get_records("""
        SELECT 'fact_state_history', count(*) FROM dw.fact_state_history
        UNION ALL SELECT 'fact_county_history', count(*) FROM dw.fact_county_history
        UNION ALL SELECT 'dim_county', count(*) FROM dw.dim_county
        UNION ALL SELECT 'fact_flip_score', count(*) FROM dw.fact_flip_score"""))
    years = hook.get_first("SELECT count(DISTINCT election_year) FROM dw.fact_state_history")[0]
    print(f"warehouse row counts: {rows}; elections: {years}")
    if rows["fact_state_history"] != 51 * years or years == 0 or min(rows.values()) == 0:
        raise AirflowException(f"warehouse incomplete: {rows}")
    return rows


with DAG(
    dag_id="batch_pipeline",
    description="Sources -> Bronze -> Silver -> GX gate -> Gold -> MLlib/MLflow -> PostgreSQL",
    doc_md=__doc__,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["lakehouse", "batch", "T14"],
) as dag:
    check_sources = SparkJobOperator(task_id="check_sources", job="check_sources")
    ingest_medsl = SparkJobOperator(task_id="ingest_medsl_to_bronze", job="bronze_history")
    ingest_census = SparkJobOperator(task_id="ingest_census_to_bronze", job="bronze_census")

    with TaskGroup("run_silver_batch") as run_silver_batch:
        silver_history = SparkJobOperator(task_id="silver_history", job="silver_history")
        silver_census = SparkJobOperator(task_id="silver_census", job="silver_census")

    # Quality GATE before Gold: a failed batch suite stops the DAG here, so
    # nothing reaches Gold, the model or the warehouse.
    run_data_quality = SparkJobOperator(
        task_id="run_data_quality", job="gx_validate",
        args=["--suites", "silver_history_county", "silver_census_county", "--fail-on-error"])
    run_gold_batch = SparkJobOperator(task_id="run_gold_batch", job="gold_batch")
    train_mllib_model = SparkJobOperator(task_id="train_mllib_model", job="train_flip_model")
    log_mlflow = PythonOperator(task_id="log_mlflow", python_callable=check_mlflow_model)
    publish = SparkJobOperator(task_id="publish_gold_to_postgres", job="publish_dw", args=["--scope", "batch"])
    check_dw = PythonOperator(task_id="check_warehouse", python_callable=check_warehouse)

    check_sources >> [ingest_medsl, ingest_census]
    ingest_medsl >> silver_history
    ingest_census >> silver_census
    run_silver_batch >> run_data_quality >> run_gold_batch >> train_mllib_model >> log_mlflow >> publish >> check_dw
