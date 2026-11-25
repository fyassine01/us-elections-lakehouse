"""Inspect the live Bronze tables and (optionally) check one simulator run (test T06).

    docker compose run --rm spark python jobs/inspect_bronze_live.py
    docker compose run --rm spark python jobs/inspect_bronze_live.py --run-id check4-20261125

With --run-id, the counts are compared with data/export/simulator/<run_id>/manifest.json:
  rows in bronze/election_live     >= expected_in_main_topic
  rows in bronze/election_live_dlq >= expected_in_dlq_topic
(">=" because NiFi or the producer may legitimately retry: at-least-once.)
Exit code 1 if the check fails, so scripts can use it.
"""
import argparse
import json
import pathlib
import sys

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lakehouse.config import BRONZE, table_path
from lakehouse.session import create_spark


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--data-dir", default="/data")
    args = parser.parse_args()

    spark = create_spark("inspect-bronze-live")
    live_path, dlq_path = table_path(BRONZE, "election_live"), table_path(BRONZE, "election_live_dlq")
    if not DeltaTable.isDeltaTable(spark, live_path):
        print(f"[FAIL] {live_path} does not exist yet: is the stream-bronze service running?")
        return 1

    live = spark.read.format("delta").load(live_path)
    dlq = spark.read.format("delta").load(dlq_path) if DeltaTable.isDeltaTable(spark, dlq_path) else None
    event_id = F.get_json_object("raw_json", "$.event_id")

    print("\n=== bronze/election_live")
    print(f"rows: {live.count():,}")
    live.groupBy("ingest_date").count().orderBy("ingest_date").show(truncate=False)
    (live.groupBy("kafka_partition")
         .agg(F.count("*").alias("rows"), F.min("kafka_offset").alias("min_offset"),
              F.max("kafka_offset").alias("max_offset"), F.max("ingestion_ts").alias("last_ingestion"))
         .orderBy("kafka_partition").show(truncate=False))
    dup = (live.groupBy(event_id.alias("event_id")).count().filter("count > 1 AND event_id IS NOT NULL"))
    print(f"event_ids received more than once (removed later in Silver): {dup.count():,}")
    print(f"rows without event_id (quarantined later in Silver): {live.filter(event_id.isNull()).count():,}")
    print("\nSample (raw, as received):")
    live.select("kafka_key", "kafka_partition", "kafka_offset", "nifi_received_ts",
                F.substring("raw_json", 1, 110).alias("raw_json_start")).orderBy(F.desc("kafka_ts")).show(5, truncate=False)

    detail = DeltaTable.forPath(spark, live_path).detail().select("numFiles", "partitionColumns", "properties")
    print("Delta detail (note delta.appendOnly=true):")
    detail.show(truncate=False)

    if dlq is not None:
        print("=== bronze/election_live_dlq")
        print(f"rows: {dlq.count():,}")
        dlq.select("dlq_reason", F.substring("raw_json", 1, 90).alias("raw_json_start")).show(5, truncate=False)

    status = 0
    if args.run_id:
        manifest_file = pathlib.Path(args.data_dir) / "export" / "simulator" / args.run_id / "manifest.json"
        manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
        in_run = F.get_json_object("raw_json", "$.run_id") == args.run_id
        got_main = live.filter(in_run).count()
        # Malformed bodies are not parseable JSON: match the run id as plain text.
        got_dlq = dlq.filter(F.col("raw_json").contains(args.run_id)).count() if dlq is not None else 0
        exp_main, exp_dlq = manifest["expected_in_main_topic"], manifest["expected_in_dlq_topic"]
        print(f"=== run {args.run_id}: main {got_main}/{exp_main}, dlq {got_dlq}/{exp_dlq}")
        ok = got_main >= exp_main and got_dlq >= exp_dlq
        print(f"[{'PASS' if ok else 'FAIL'}] T06 Kafka -> Spark Structured Streaming -> Delta Bronze")
        if not ok:
            print("Missing rows: wait one more trigger (10 s), check NiFi queues and "
                  "'docker compose logs stream-bronze'.")
            status = 1

    spark.stop()
    return status


if __name__ == "__main__":
    sys.exit(main())
