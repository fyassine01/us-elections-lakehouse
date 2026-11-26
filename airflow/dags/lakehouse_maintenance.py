"""
### lakehouse_maintenance: nightly care of the Delta tables and the live quality report

1. Great Expectations on the live Silver tables + the quarantine negative control
2. Delta OPTIMIZE (compaction / Z-ORDER) and VACUUM (7-day retention) of the
   tables that receive many small streaming writes

Runs at 03:00 UTC, when no election-night demo is running. OPTIMIZE never
changes data (dataChange=false); a conflict with a running writer fails only
that table, and the task retries.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG

from common.spark_job import DEFAULT_ARGS, SparkJobOperator

with DAG(
    dag_id="lakehouse_maintenance",
    description="Live GX suites, then Delta OPTIMIZE + VACUUM",
    doc_md=__doc__,
    start_date=datetime(2026, 1, 1),
    schedule="0 3 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "retries": 2, "retry_delay": timedelta(minutes=10)},
    tags=["lakehouse", "maintenance"],
) as dag:
    live_quality = SparkJobOperator(
        task_id="validate_live_quality", job="gx_validate",
        args=["--suites", "silver_live_current", "silver_live_events_sample", "quarantine_negative_control",
              "--fail-on-error"])
    # Maintenance runs even if a live suite failed (trigger_rule all_done): the data
    # still needs compacting, and the failed suite stays red in the UI.
    optimize_vacuum = SparkJobOperator(task_id="optimize_and_vacuum", job="maintain_delta",
                                       args=["--retention-hours", "168"], trigger_rule="all_done")
    live_quality >> optimize_vacuum
