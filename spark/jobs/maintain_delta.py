"""Delta Lake maintenance: OPTIMIZE (compaction, optional Z-ORDER) then VACUUM.

    docker compose run --rm spark python jobs/maintain_delta.py                 # all tables, keep 7 days
    docker compose run --rm spark python jobs/maintain_delta.py --dry-run       # what VACUUM would delete
    docker compose run --rm spark python jobs/maintain_delta.py --tables silver/live_county_events

Why: streaming writes many SMALL files (one per micro-batch and partition).
OPTIMIZE rewrites them into fewer, larger files (faster reads, less S3 listing);
VACUUM then deletes the files no version younger than the retention still uses.

Safety
  * retention >= 168 h (7 days): Delta's own check refuses less, and it keeps
    time travel + lets a stopped stream resume from files it has not read yet
  * OPTIMIZE only rewrites with dataChange=false: allowed on append-only tables,
    and a streaming reader does not see the rewritten files as new data
  * a conflict with a concurrent writer (e.g. silver-live's MERGE) fails ONLY
    that table; the job reports it and the next run retries
"""
import argparse
import datetime as dt
import json
import pathlib
import sys

from delta.tables import DeltaTable

from lakehouse.config import BRONZE, GOLD, SILVER, table_path
from lakehouse.dq import update_freshness
from lakehouse.session import create_spark

# (layer, table, z-order columns): the tables that receive many small writes,
# plus the big Gold live tables read by the dashboard publisher.
TABLES = [
    (BRONZE, "election_live", []),
    (BRONZE, "election_live_dlq", []),
    (SILVER, "live_county_events", ["county_fips"]),
    (SILVER, "live_county_current", []),
    (SILVER, "_quarantine/live_events", []),
    (SILVER, "_dq_metrics", []),
    (GOLD, "state_live", ["state_po"]),
    (GOLD, "state_predictions", []),
    (GOLD, "reconciliation_county", []),
]
REPORTS = pathlib.Path("/reports/maintenance")


def detail(spark, path: str) -> dict:
    row = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()
    return {"files": int(row["numFiles"]), "bytes": int(row["sizeInBytes"])}


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--retention-hours", type=int, default=168)
    p.add_argument("--dry-run", action="store_true", help="VACUUM DRY RUN: list, delete nothing")
    p.add_argument("--tables", nargs="*", default=None, help="layer/table, e.g. silver/live_county_events")
    args = p.parse_args()
    if args.retention_hours < 168:
        p.error("retention below 168 h (7 days) is refused: it could break time travel and streams")

    spark = create_spark("maintain-delta")
    selected = [t for t in TABLES if not args.tables or f"{t[0]}/{t[1]}" in args.tables]
    report, failed = [], 0
    for layer, table, zorder in selected:
        path = table_path(layer, table)
        if not DeltaTable.isDeltaTable(spark, path):
            print(f"[maintain] skip {layer}/{table}: not created yet")
            continue
        entry = {"table": f"{layer}/{table}"}
        try:
            entry["before"] = detail(spark, path)
            dt_ = DeltaTable.forPath(spark, path)
            builder = dt_.optimize()
            metrics = (builder.executeZOrderBy(*zorder) if zorder else builder.executeCompaction()).first()
            m = metrics["metrics"]
            entry["optimize"] = {"files_removed": int(m["numFilesRemoved"]), "files_added": int(m["numFilesAdded"])}
            if args.dry_run:
                files = spark.sql(f"VACUUM delta.`{path}` RETAIN {args.retention_hours} HOURS DRY RUN").count()
                entry["vacuum_dry_run_files"] = files
            else:
                dt_.vacuum(args.retention_hours)
            entry["after"] = detail(spark, path)
            entry["status"] = "ok"
            print(f"[maintain] {layer}/{table}: files {entry['before']['files']} -> {entry['after']['files']} "
                  f"(optimize -{entry['optimize']['files_removed']} +{entry['optimize']['files_added']})", flush=True)
        except Exception as exc:  # noqa: BLE001 - one conflicting table must not stop the others
            failed += 1
            entry["status"] = "failed"
            entry["error"] = str(exc).splitlines()[0][:300]
            print(f"[maintain] {layer}/{table} FAILED: {entry['error']}", flush=True)
        report.append(entry)

    REPORTS.mkdir(parents=True, exist_ok=True)
    name = f"maintenance-{dt.datetime.utcnow():%Y%m%dT%H%M%S}.json"
    (REPORTS / name).write_text(json.dumps({"retention_hours": args.retention_hours, "dry_run": args.dry_run,
                                            "tables": report}, indent=2) + "\n", encoding="utf-8")
    update_freshness("maintenance.delta", sum(1 for e in report if e.get("status") == "ok"))
    print(f"[maintain] report reports/maintenance/{name}; {failed} failure(s)")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
