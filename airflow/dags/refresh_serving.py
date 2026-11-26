"""
### refresh_serving: keep the warehouse in step with the speed layer

Every 10 minutes, **only if Silver live changed since the last publish**:

1. verify that the batch Gold tables (inputs of Gold live) exist
2. rebuild Gold live + the Lambda reconciliation for the latest run
3. score it with the registered model (MLflow alias `current`)
4. publish the run to PostgreSQL (one transaction)
5. record and check freshness

The streaming jobs (stream-bronze, silver-live) keep running on their own:
this DAG reads what they produced, it never drives the stream.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from common.spark_job import DEFAULT_ARGS, SparkJobOperator

FRESHNESS_SQL = """
SELECT dataset, last_success_ts, last_event_ts, row_count
FROM dw.pipeline_freshness
WHERE dataset IN ('silver.live_county_current', 'gold.state_live', 'gold.state_predictions',
                  'dw.fact_state_live', 'dw.fact_swing_prediction', 'dw.fact_reconciliation')
ORDER BY dataset"""


def live_data_changed(**_) -> bool:
    """Skip the whole run (tasks 'skipped', DAG run 'success') when nothing new arrived."""
    hook = PostgresHook(postgres_conn_id="elections_dw_ro")
    rows = {r[0]: r[1] for r in hook.get_records(
        "SELECT dataset, last_success_ts FROM dw.pipeline_freshness "
        "WHERE dataset IN ('silver.live_county_current', 'dw.fact_state_live')")}
    silver, published = rows.get("silver.live_county_current"), rows.get("dw.fact_state_live")
    print(f"silver live updated at {silver}, warehouse live published at {published}")
    return silver is not None and (published is None or silver > published)


def record_freshness(**_):
    hook = PostgresHook(postgres_conn_id="elections_dw_ro")
    rows = hook.get_records(FRESHNESS_SQL)
    for dataset, success, event, count in rows:
        print(f"{dataset:28s} refreshed {success}  last event {event}  rows {count}")
    lag = hook.get_first("SELECT now() - last_success_ts FROM dw.pipeline_freshness "
                         "WHERE dataset = 'dw.fact_state_live'")
    print(f"warehouse live data age: {lag[0] if lag else 'never published'}")
    return {r[0]: str(r[1]) for r in rows}


with DAG(
    dag_id="refresh_serving",
    description="Silver live -> Gold live + reconciliation -> predictions -> PostgreSQL",
    doc_md=__doc__,
    start_date=datetime(2026, 1, 1),
    schedule=timedelta(minutes=10),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=30),
    default_args=DEFAULT_ARGS,
    tags=["lakehouse", "serving", "live"],
) as dag:
    changed = ShortCircuitOperator(task_id="live_data_changed", python_callable=live_data_changed)
    # Gold live is built from the batch Gold tables: check they exist before spending a Spark run.
    verify = SparkJobOperator(task_id="verify_gold_tables", job="publish_dw",
                              args=["--scope", "batch", "--check-only"])
    gold_live = SparkJobOperator(task_id="build_gold_live", job="gold_live")
    score = SparkJobOperator(task_id="score_live_run", job="predict_live")
    publish = SparkJobOperator(task_id="refresh_dw_tables", job="publish_dw", args=["--scope", "live"])
    freshness = PythonOperator(task_id="record_freshness", python_callable=record_freshness)

    changed >> verify >> gold_live >> score >> publish >> freshness
