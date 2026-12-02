"""Speed layer, step 2: Bronze election_live -> Silver (validated, deduplicated, current state).

Reads the Bronze Delta table as a STREAM (micro-batches) and, for each batch:

  1. parse raw_json with the explicit LIVE_EVENT_SCHEMA
  2. apply the business rules        -> invalid rows to silver/_quarantine/live_events
  3. remove duplicates by event_id    (inside the batch, then against the table)
       -> silver/live_county_events      every distinct valid event (insert-only MERGE)
  4. keep the LATEST cumulative snapshot per (run_id, election_year, county_fips)
       -> silver/live_county_current     MERGE: update only if update_seq is higher
     A snapshot REPLACES the previous one: votes are never added up.
  5. record quality metrics (PostgreSQL dw.dq_metrics, silver/_dq_metrics, JSON report)

Order matters: validate BEFORE choosing the latest snapshot, otherwise a
corrupted event with the same county and seq could win.

Modes
  continuous (service silver-live):  python jobs/silver_live.py
  catch-up once (Airflow / tests):   python jobs/silver_live.py --once
Both share the same checkpoint, so they never process a Bronze row twice.
"""
import argparse
import os
import signal
import sys

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse import transforms as T
from lakehouse.config import BRONZE, SILVER, checkpoint_path, quarantine_path, table_path
from lakehouse.dq import record_dq, update_freshness
from lakehouse.quality import add_quarantine_metadata, rule_failure_counts, split_valid, with_rule_results
from lakehouse.schemas import LIVE_EVENT_SCHEMA
from lakehouse.session import create_spark

SOURCE = table_path(BRONZE, "election_live")
EVENTS = table_path(SILVER, "live_county_events")
CURRENT = table_path(SILVER, "live_county_current")
QUARANTINE = quarantine_path("live_events")
TRIGGER = os.getenv("SILVER_LIVE_TRIGGER", "15 seconds")

EVENT_COLUMNS = ["event_id", "run_id", "election_year", "update_seq", "event_ts_parsed",
                 "state_po", "county_fips", "county_name", "votes_dem", "votes_rep", "votes_other",
                 "total_votes_counted", "expected_total_votes", "expected_reliable", "pct_reporting",
                 "source", "is_simulated", "kafka_partition", "kafka_offset", "kafka_ts",
                 "nifi_received_ts", "ingestion_ts"]


def ensure_tables(spark: SparkSession, sample: DataFrame) -> None:
    """Create the two Silver tables (empty) from the batch schema on first use."""
    for path in (EVENTS, CURRENT):
        if not DeltaTable.isDeltaTable(spark, path):
            (sample.limit(0).withColumn("_silver_ts", F.current_timestamp())
                   .write.format("delta").mode("append").save(path))


def process_batch(batch: DataFrame, batch_id: int) -> None:
    spark = batch.sparkSession
    rows_in = batch.count()
    if rows_in == 0:
        return
    run_id = f"silver_live-b{batch_id:06d}"

    parsed = T.parse_live(batch, LIVE_EVENT_SCHEMA)
    checked = with_rule_results(parsed, T.live_rules()).cache()
    valid, rejected = split_valid(checked)

    # ---- quarantine (kept with the raw payload and the list of violated rules)
    n_rejected = rejected.count()
    if n_rejected:
        (add_quarantine_metadata(rejected, "live_events", run_id)
            .select("raw_json", "dq_failed_rules", "event_id", "run_id", "county_fips", "state_po",
                    "update_seq", "injected_fault", "kafka_partition", "kafka_offset", "kafka_ts",
                    "_dq_dataset", "_dq_run_id", "_quarantined_ts")
            .write.format("delta").mode("append")
            # idempotent if Spark retries this micro-batch: Delta skips a (txnAppId, txnVersion) already written
            .option("txnAppId", "silver_live_quarantine").option("txnVersion", batch_id)
            .save(QUARANTINE))

    # ---- dedup 1: inside the micro-batch
    n_valid = valid.count()
    unique = T.dedup_events(valid).select(*EVENT_COLUMNS).cache()
    n_unique = unique.count()
    ensure_tables(spark, unique)

    # ---- dedup 2: against events already in Silver (insert-only MERGE = idempotent)
    # Materialise via localCheckpoint(eager=True) AND update live_county_current
    # BEFORE merging into live_county_events: committing to live_county_events
    # invalidates any cached DataFrame whose logical plan reads live_county_events,
    # which would otherwise turn the left_anti join into 0 rows!
    events_table = DeltaTable.forPath(spark, EVENTS)
    new_events = (unique.join(events_table.toDF().select("event_id"), "event_id", "left_anti")
                        .localCheckpoint(eager=True))
    n_new = new_events.count()
    last_event = new_events.agg(F.max("event_ts_parsed")).first()[0] if n_new else None

    # ---- current state: latest snapshot per county, never a sum
    # Null-safe (<=> / eqNullSafe) so ad-hoc test events with run_id IS NULL still merge cleanly.
    stale = 0
    if n_new:
        latest = T.latest_per_county(new_events).withColumn("_silver_ts", F.current_timestamp())
        current_table = DeltaTable.forPath(spark, CURRENT)
        join_cond = [F.col(f"s.{k}").eqNullSafe(F.col(f"t.{k}")) for k in T.LIVE_KEY]
        stale = (latest.alias("s").join(current_table.toDF().alias("t"), join_cond)
                       .filter(F.col("s.update_seq") <= F.col("t.update_seq")).count())
        key = " AND ".join(f"t.{k} <=> s.{k}" for k in T.LIVE_KEY)
        (current_table.alias("t")
            .merge(latest.alias("s"), key)
            .whenMatchedUpdateAll(condition="s.update_seq > t.update_seq")
            .whenNotMatchedInsertAll()
            .execute())

        (events_table.alias("t")
            .merge(new_events.withColumn("_silver_ts", F.current_timestamp()).alias("s"),
                   "t.event_id = s.event_id")
            .whenNotMatchedInsertAll()
            .execute())

    failures = rule_failure_counts(rejected) if n_rejected else {}
    record_dq(spark, run_id=run_id, dataset="live_events", layer="silver",
              rows_in=rows_in, rows_valid=n_new, rows_quarantined=n_rejected,
              duplicates_removed=(n_valid - n_unique) + (n_unique - n_new), rule_failures=failures,
              extra={"batch_id": batch_id, "duplicates_in_batch": n_valid - n_unique,
                     "duplicates_vs_table": n_unique - n_new,
                     "late_or_stale_snapshots_ignored": stale})
    update_freshness("silver.live_county_current", spark.read.format("delta").load(CURRENT).count(), last_event)

    checked.unpersist()
    unique.unpersist()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="process what is available, then stop")
    args = parser.parse_args()

    spark = create_spark("silver-live")
    if not DeltaTable.isDeltaTable(spark, SOURCE):
        print(f"{SOURCE} does not exist yet: start stream-bronze first (chunk 4).")
        return 1

    stream = (spark.readStream.format("delta")
                   .option("maxFilesPerTrigger", 200)
                   # chunk 12: a governed purge of test data (purge_run.py) DELETEs rows in
                   # Bronze; the stream ignores such commits instead of stopping on them
                   .option("skipChangeCommits", "true")
                   .load(SOURCE)
                   .writeStream.queryName("silver_live")
                   .foreachBatch(process_batch)
                   .option("checkpointLocation", checkpoint_path(SILVER, "silver_live")))
    query = (stream.trigger(availableNow=True) if args.once
             else stream.trigger(processingTime=TRIGGER)).start()
    print(f"[silver-live] {'catch-up' if args.once else 'continuous'} mode, {SOURCE} -> {CURRENT}", flush=True)

    if args.once:
        try:
            query.awaitTermination()
        except Exception as exc:  # noqa: BLE001 - StreamingQueryException
            print(f"[silver-live] failed: {exc}", flush=True)
            return 1
        finally:
            spark.stop()
        return 0

    stop = {"requested": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(requested=True))
    signal.signal(signal.SIGINT, lambda *_: stop.update(requested=True))
    failed = False
    try:
        while not stop["requested"] and not query.awaitTermination(timeout=5):
            pass
    except Exception as exc:  # noqa: BLE001 - the query died: Docker restarts the service
        print(f"[silver-live] query failed: {exc}", flush=True)
        failed = True
    if query.isActive:
        query.stop()
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
