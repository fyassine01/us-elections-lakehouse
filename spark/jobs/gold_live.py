"""Speed layer, Gold + Lambda reconciliation for one simulation run (tests T10/T11).

    docker compose run --rm spark python jobs/gold_live.py                    # latest run, once
    docker compose run --rm spark python jobs/gold_live.py --run-id swing2020
    docker compose up -d gold-live          # service: --watch 30 (recompute every 30 s)

Steps (each one replaces ONLY the rows of this run, so it is idempotent)
  1. gold/state_live             state x snapshot, latest snapshot per county then summed
  2. gold/county_live_final      final valid state of every county (from Silver current)
  3. gold/reconciliation_county  batch (Silver 2020) vs live, status + reason per county
  4. gold/reconciliation_state   same per state, with the non-county gap made explicit
  5. reports/reconciliation/<run_id>.md + .json   the explanation (faults sent vs observed)

Needs: make gold-batch (gold/state_history) and a run processed by silver-live.
"""
import argparse
import os
import signal
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse.config import SILVER
from lakehouse.dq import update_freshness
from lakehouse.gold import (check_run_id, latest_live_run, read_run, register_gold, register_reference,
                            register_silver, register_truth, replace_run, table_version)
from lakehouse.recon_report import fault_evidence, write_report
from lakehouse.session import MAX_CONSECUTIVE_FAILURES, create_spark, jvm_is_gone
from lakehouse.sql import run_sql


def build(spark: SparkSession, run_id: str, snapshot_seconds: int, data_dir: str) -> dict:
    missing = register_silver(spark, ["silver_history_county", "silver_history_noncounty",
                                      "silver_live_events", "silver_live_current"])
    missing += register_gold(spark, ["state_history"])
    if missing:
        raise RuntimeError(f"missing inputs {missing}: run make silver-batch, make gold-batch "
                           "and process a simulation with silver-live first")
    register_reference(spark)
    manifest = register_truth(spark, data_dir, run_id)

    # 1. live view per state and snapshot
    state_live = run_sql(spark, "gold/state_live", run_id=run_id, snapshot_seconds=snapshot_seconds)
    replace_run(spark, state_live, "state_live", run_id)

    # 2. final state per county; read back from Delta = one stable snapshot for steps 3-4
    replace_run(spark, run_sql(spark, "gold/county_live_final", run_id=run_id), "county_live_final", run_id)
    read_run(spark, "county_live_final", run_id).createOrReplaceTempView("gold_county_live_final")

    # 3-4. reconciliation
    replace_run(spark, run_sql(spark, "gold/reconciliation_county", run_id=run_id),
                "reconciliation_county", run_id)
    county = read_run(spark, "reconciliation_county", run_id)
    county.createOrReplaceTempView("gold_reconciliation_county")
    replace_run(spark, run_sql(spark, "gold/reconciliation_state", run_id=run_id),
                "reconciliation_state", run_id)
    state = read_run(spark, "reconciliation_state", run_id)

    # 5. explanation
    summary = write_report(run_id, county, state, fault_evidence(spark, run_id, manifest))
    live = read_run(spark, "state_live", run_id)
    stats = live.agg(F.count("*").alias("rows"), F.max("last_event_ts").alias("last")).first()
    update_freshness("gold.state_live", stats["rows"], stats["last"])
    print(f"[gold-live] {run_id}: {stats['rows']:,} state x snapshot rows, "
          f"counties {summary['counties_by_status']}", flush=True)
    print(f"[gold-live] {summary['verdict']}", flush=True)
    print(f"[gold-live] report: reports/reconciliation/{run_id}.md", flush=True)
    return summary


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", default=None, help="default: most recent run in Silver")
    parser.add_argument("--snapshot-seconds", type=int,
                        default=int(os.getenv("GOLD_SNAPSHOT_SECONDS", "30")),
                        help="event-time step of the state_live grid")
    parser.add_argument("--watch", type=int, default=0, metavar="SECONDS",
                        help="recompute every N seconds when Silver changed (0 = once)")
    parser.add_argument("--data-dir", default=os.getenv("DATA_DIR", "/data"))
    parser.add_argument("--fail-on-unexplained", action="store_true")
    args = parser.parse_args()
    if args.snapshot_seconds < 1:
        parser.error("--snapshot-seconds must be >= 1")

    spark = create_spark("gold-live")
    if not args.watch:
        run_id = args.run_id or latest_live_run(spark)
        if not run_id:
            print("[gold-live] no simulation run in Silver yet (chunk 5).")
            return 1
        summary = build(spark, check_run_id(run_id), args.snapshot_seconds, args.data_dir)
        spark.stop()
        return 1 if args.fail_on_unexplained and summary["unexplained_counties"] else 0

    # ---- watch mode (service gold-live): cheap check of the Silver version, rebuild on change
    stop = {"requested": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(requested=True))
    signal.signal(signal.SIGINT, lambda *_: stop.update(requested=True))
    last_seen, failures, tag = None, 0, "gold-live"
    while not stop["requested"]:
        try:
            # Watch BOTH Silver tables. silver_live commits live_county_current BEFORE
            # live_county_events (see silver_live.py); watching only "current" let a rebuild
            # start between the two commits, read the events without the newest update and
            # then never rebuild (seen on run video-20261129T163117: Nevada short by 3,536 votes).
            current_v = table_version(spark, SILVER, "live_county_current")
            events_v = table_version(spark, SILVER, "live_county_events")
            version = None if current_v is None else (current_v, events_v)
            run_id = args.run_id or latest_live_run(spark)
            if version is not None and run_id and (version, run_id) != last_seen:
                build(spark, check_run_id(run_id), args.snapshot_seconds, args.data_dir)
                last_seen = (version, run_id)
            failures = 0
        except Exception as exc:  # noqa: BLE001 - a transient error: the next round retries
            failures += 1
            print(f"[{tag}] round failed ({failures}/{MAX_CONSECUTIVE_FAILURES}): {exc}", flush=True)
            if jvm_is_gone(exc) or failures >= MAX_CONSECUTIVE_FAILURES:
                # The Spark JVM is dead (OOM kill, crash): retrying cannot work. Exit non-zero
                # so Docker ("restart: unless-stopped") restarts the service with a fresh JVM.
                print(f"[{tag}] Spark is not usable any more: exiting so Docker restarts the service",
                      flush=True)
                return 1
        for _ in range(args.watch):
            if stop["requested"]:
                break
            time.sleep(1)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
