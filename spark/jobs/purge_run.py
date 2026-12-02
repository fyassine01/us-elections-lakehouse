"""Governed deletion of ONE simulation run everywhere it went (chunk 12, governance).

    make purge-run run=swing2020 dry=1          # what would be deleted (counts only)
    make purge-run run=swing2020                # delete Silver/Gold/warehouse/files of the run
    make purge-run run=swing2020 bronze=1       # ... and its raw messages in Bronze too

    docker compose run --rm spark python jobs/purge_run.py --run-id swing2020 --dry-run
    docker compose run --rm spark python jobs/purge_run.py --run-id swing2020 --yes [--include-bronze]

Why: the guide asks for a procedure to delete test data. The simulator's runs are
test data; the run_id travels from each event to dw.live_run (see docs/lineage.md),
so a run can be removed precisely without touching history or other runs.

Order: upstream first, so that no job can rebuild the run from a layer not yet
purged, and everything under the publish advisory lock, so that no publish_dw
(publish-live, refresh_serving) can run in the middle:
  1. Bronze raw messages  (only with --include-bronze, see below)
  2. Silver live + quarantine
  3. Gold run tables      (a gold-live rebuild now finds nothing for the run)
  4. PostgreSQL: DELETE FROM dw.live_run -> ON DELETE CASCADE removes the live facts,
     predictions and reconciliation of the run
  5. Local files: data/export/simulator/<run>/ and reports/reconciliation/<run>.*
  6. Audit record: reports/governance/purge-<run>-<UTC time>.json

Bronze is append-only (delta.appendOnly=true) on purpose: nothing may rewrite raw
data by accident. A governed purge is the one exception: the property is lifted
for the DELETE and set back in a `finally` block, and the audit record says so.
stream-bronze and silver-live must be stopped meanwhile (make purge-run does it);
silver-live reads Bronze with skipChangeCommits, so it ignores the DELETE commits.

Delta DELETE is logical: the rows leave the current version at once, the old
files stay readable by time travel until VACUUM (168 h, make maintain or the
weekly maintenance DAG) removes them physically. Kafka keeps the messages until
its own retention (7 days) ends. Both delays are stated in the audit record.

Not touched: history (MEDSL, Census), the model, dq_metrics and gx_validations
(technical metadata keyed by job run, not by simulation run).
"""
from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import getpass
import json
import os
import pathlib
import shutil
import sys

import psycopg2
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from jobs.publish_dw import publish_lock
from lakehouse.config import BRONZE, GOLD, SETTINGS, quarantine_path, table_path
from lakehouse.gold import check_run_id, is_delta
from lakehouse.session import create_spark

DATA = pathlib.Path("/data")
REPORTS = pathlib.Path("/reports")
RUN_IN_JSON = r'"run_id"\s*:\s*"([^"]+)"'          # works on malformed JSON too (DLQ, quarantine)


def _json_run_id(column: str = "raw_json"):
    return F.regexp_extract(F.col(column), RUN_IN_JSON, 1)


# (label, path, predicate builder) — the predicate selects the rows of one run
GOLD_TABLES = [(f"gold.{t}", table_path(GOLD, t), lambda r: F.col("run_id") == r)
               for t in ("state_predictions", "reconciliation_state", "reconciliation_county",
                         "county_live_final", "state_live")]
SILVER_TABLES = [
    ("silver.live_county_current", table_path("silver", "live_county_current"), lambda r: F.col("run_id") == r),
    ("silver.live_county_events", table_path("silver", "live_county_events"), lambda r: F.col("run_id") == r),
    ("silver.quarantine_live_events", quarantine_path("live_events"),
     lambda r: F.coalesce(F.col("run_id"), _json_run_id()) == r),
]
BRONZE_TABLES = [
    ("bronze.election_live", table_path(BRONZE, "election_live"), lambda r: _json_run_id() == r),
    ("bronze.election_live_dlq", table_path(BRONZE, "election_live_dlq"), lambda r: _json_run_id() == r),
]


def pg():
    s = SETTINGS
    return psycopg2.connect(host=s.pg_host, port=s.pg_port, dbname=s.pg_db, user=s.pg_user,
                            password=s.pg_password, connect_timeout=10, application_name="purge_run")


def last_commit_age(spark, path: str) -> tuple[str, float]:
    row = DeltaTable.forPath(spark, path).history(1).first()
    ts = row["timestamp"].replace(tzinfo=dt.timezone.utc)
    return row["operation"], (dt.datetime.now(dt.timezone.utc) - ts).total_seconds()


def purge_delta(spark, label: str, path: str, predicate, dry_run: bool, append_only: bool) -> dict:
    if not is_delta(spark, path):
        return {"table": label, "status": "absent", "rows": 0}
    rows = spark.read.format("delta").load(path).filter(predicate).count()
    entry = {"table": label, "rows": rows, "status": "would delete" if dry_run else "deleted"}
    if dry_run or rows == 0:
        entry["status"] = entry["status"] if rows else "nothing to delete"
        return entry
    table = DeltaTable.forPath(spark, path)
    if append_only:
        spark.sql(f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES ('delta.appendOnly' = 'false')")
        entry["append_only_lifted"] = True
    try:
        table.delete(predicate)
    finally:
        if append_only:                     # always put the protection back, even after a failure
            spark.sql(f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES ('delta.appendOnly' = 'true')")
    entry["version_after"] = int(table.history(1).first()["version"])
    return entry


def purge_warehouse(run_id: str, dry_run: bool) -> dict:
    with contextlib.closing(pg()) as conn, conn.cursor() as cur:
        counts = {}
        for t in ("fact_state_live", "fact_swing_prediction", "fact_reconciliation", "live_run"):
            cur.execute(f"SELECT count(*) FROM dw.{t} WHERE run_id = %s", (run_id,))   # fixed names only
            counts[f"dw.{t}"] = int(cur.fetchone()[0])
        if dry_run or counts["dw.live_run"] == 0:
            conn.rollback()
            return {"status": "would delete" if dry_run else "nothing to delete", "rows": counts}
        cur.execute("DELETE FROM dw.live_run WHERE run_id = %s", (run_id,))       # cascades to the facts
        conn.commit()
        return {"status": "deleted", "rows": counts}


def purge_files(run_id: str, dry_run: bool) -> list[dict]:
    targets = [DATA / "export" / "simulator" / run_id, *sorted((REPORTS / "reconciliation").glob(f"{run_id}.*"))]
    out = []
    for path in targets:
        if not path.exists():
            continue
        out.append({"path": str(path), "status": "would delete" if dry_run else "deleted"})
        if not dry_run:
            shutil.rmtree(path) if path.is_dir() else path.unlink()
    return out


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--dry-run", action="store_true", help="count only, change nothing")
    p.add_argument("--include-bronze", action="store_true", help="also delete the raw messages of the run")
    p.add_argument("--yes", action="store_true", help="confirm the deletion (required unless --dry-run)")
    p.add_argument("--force", action="store_true", help="skip the 'stream still writing' guard")
    args = p.parse_args()
    run_id = check_run_id(args.run_id)
    if not args.dry_run and not args.yes:
        p.error("refusing to delete without --yes (try --dry-run first)")

    spark = create_spark("purge_run")
    if args.include_bronze and not args.dry_run and not args.force:
        label, path, _ = BRONZE_TABLES[0]
        if is_delta(spark, path):
            op, age = last_commit_age(spark, path)
            if op == "STREAMING UPDATE" and age < 120:
                print(f"[purge] {label} received a streaming write {age:.0f} s ago: stop stream-bronze and "
                      "silver-live first (make purge-run does it), or pass --force", file=sys.stderr)
                return 2

    started = dt.datetime.now(dt.timezone.utc)
    audit = {"run_id": run_id, "dry_run": args.dry_run, "include_bronze": args.include_bronze,
             "operator": os.getenv("PURGE_OPERATOR") or getpass.getuser(), "started_at": started.isoformat(),
             "delta": [], "warehouse": None, "files": []}
    with publish_lock():                     # no publish_dw may run until the warehouse is purged too
        if args.include_bronze:
            for label, path, pred in BRONZE_TABLES:
                audit["delta"].append(purge_delta(spark, label, path, pred(run_id), args.dry_run, append_only=True))
        for label, path, pred in SILVER_TABLES + GOLD_TABLES:
            audit["delta"].append(purge_delta(spark, label, path, pred(run_id), args.dry_run, append_only=False))
        audit["warehouse"] = purge_warehouse(run_id, args.dry_run)
    spark.stop()
    audit["files"] = purge_files(run_id, args.dry_run)
    audit["finished_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
    audit["physical_deletion"] = ("Delta: old files removed by VACUUM after 168 h (make maintain); "
                                  "Kafka: messages expire with the topic retention (7 days)")

    for d in audit["delta"]:
        print(f"[purge] {d['table']:<34} {d['status']:<18} {d['rows']:>9,} rows")
    print(f"[purge] warehouse {audit['warehouse']['status']}: {audit['warehouse']['rows']}")
    for f in audit["files"]:
        print(f"[purge] {f['status']}: {f['path']}")
    if not args.dry_run:
        out = REPORTS / "governance" / f"purge-{run_id}-{started.strftime('%Y%m%dT%H%M%SZ')}.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(audit, indent=2, default=str), encoding="utf-8")
        print(f"[purge] audit record: {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
