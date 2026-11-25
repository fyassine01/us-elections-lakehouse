"""Record data-quality metrics and freshness in three places:

  1. PostgreSQL dw.dq_metrics / dw.pipeline_freshness -> dashboard (chunk 10)
  2. Delta table s3a://silver/_dq_metrics             -> history inside the lake
  3. JSON file /reports/dq/<dataset>/<run_id>.json     -> evidence for the report

The rows are tiny (one per job run or micro-batch), so they are written from
the driver with psycopg2 instead of Spark JDBC (which cannot write JSONB).
"""
from __future__ import annotations

import datetime as dt
import json
import pathlib

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql.types import (BooleanType, LongType, StringType, StructField,
                               StructType, TimestampType)

from lakehouse.config import SETTINGS, SILVER, table_path

REPORTS_DIR = pathlib.Path("/reports/dq")

DQ_DELTA_SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("run_ts", TimestampType()),
    StructField("dataset", StringType()),
    StructField("layer", StringType()),
    StructField("rows_in", LongType()),
    StructField("rows_valid", LongType()),
    StructField("rows_quarantined", LongType()),
    StructField("duplicates_removed", LongType()),
    StructField("rule_failures", StringType()),   # JSON text
    StructField("gx_success", BooleanType()),
])


def _connect():
    return psycopg2.connect(host=SETTINGS.pg_host, port=SETTINGS.pg_port, dbname=SETTINGS.pg_db,
                            user=SETTINGS.pg_user, password=SETTINGS.pg_password, connect_timeout=10)


def record_dq(spark: SparkSession, *, run_id: str, dataset: str, layer: str, rows_in: int,
              rows_valid: int, rows_quarantined: int, duplicates_removed: int = 0,
              rule_failures: dict | None = None, extra: dict | None = None) -> dict:
    now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    failures = rule_failures or {}
    row = {
        "run_id": run_id, "run_ts": now, "dataset": dataset, "layer": layer,
        "rows_in": int(rows_in), "rows_valid": int(rows_valid),
        "rows_quarantined": int(rows_quarantined), "duplicates_removed": int(duplicates_removed),
        "rule_failures": json.dumps(failures, sort_keys=True), "gx_success": None,
    }

    with _connect() as conn, conn.cursor() as cur:
        cur.execute(
            """INSERT INTO dw.dq_metrics (run_id, run_ts, dataset, layer, rows_in, rows_valid,
                                          rows_quarantined, duplicates_removed, rule_failures)
               VALUES (%(run_id)s, %(run_ts)s, %(dataset)s, %(layer)s, %(rows_in)s, %(rows_valid)s,
                       %(rows_quarantined)s, %(duplicates_removed)s, %(rule_failures)s::jsonb)
               ON CONFLICT (run_id, dataset) DO UPDATE SET
                 run_ts = EXCLUDED.run_ts, rows_in = EXCLUDED.rows_in,
                 rows_valid = EXCLUDED.rows_valid, rows_quarantined = EXCLUDED.rows_quarantined,
                 duplicates_removed = EXCLUDED.duplicates_removed,
                 rule_failures = EXCLUDED.rule_failures""", row)

    (spark.createDataFrame([row], DQ_DELTA_SCHEMA)
          .write.format("delta").mode("append").save(table_path(SILVER, "_dq_metrics")))

    report = {**row, "run_ts": now.isoformat() + "Z", "rule_failures": failures, **(extra or {})}
    out = REPORTS_DIR / dataset
    out.mkdir(parents=True, exist_ok=True)
    (out / f"{run_id}.json").write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
    print(f"[dq] {dataset}: in={rows_in:,} valid={rows_valid:,} quarantined={rows_quarantined:,} "
          f"duplicates_removed={duplicates_removed:,} failures={failures}", flush=True)
    return report


def update_freshness(dataset: str, row_count: int, last_event_ts: dt.datetime | None = None) -> None:
    with _connect() as conn, conn.cursor() as cur:
        cur.execute(
            """INSERT INTO dw.pipeline_freshness (dataset, last_success_ts, last_event_ts, row_count)
               VALUES (%s, now(), %s, %s)
               ON CONFLICT (dataset) DO UPDATE SET last_success_ts = now(),
                 last_event_ts = COALESCE(EXCLUDED.last_event_ts, dw.pipeline_freshness.last_event_ts),
                 row_count = EXCLUDED.row_count""",
            (dataset, last_event_ts, int(row_count)))
