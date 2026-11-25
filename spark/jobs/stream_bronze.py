"""Speed layer, step 1: Kafka -> Bronze Delta, continuously (Spark Structured Streaming).

Two streaming queries in one driver:
  election_live      : topic election_results     -> s3a://bronze/election_live
  election_live_dlq  : topic election_results_dlq -> s3a://bronze/election_live_dlq

Bronze rules applied here:
  - the payload is stored as RAW TEXT (raw_json): no parsing, no filtering;
  - Kafka coordinates (topic, partition, offset, timestamp) and the NiFi
    reception time are kept for lineage and replay;
  - the tables are created append-only (delta.appendOnly=true): Bronze is
    immutable, nobody can UPDATE or DELETE a received event.

Delivery: Kafka source + Delta sink + checkpoint = exactly-once INTO Bronze
(a restarted query resumes from the checkpointed offsets, and Delta ignores a
batch it has already committed). Duplicates created BEFORE Kafka (producer or
NiFi retries) are still in Bronze on purpose: Silver removes them by event_id.

This job runs on its own (service stream-bronze), independently of Airflow.
"""
import os
import signal
import sys

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from lakehouse.config import BRONZE, SETTINGS, checkpoint_path, table_path
from lakehouse.schemas import BRONZE_KAFKA_SCHEMA
from lakehouse.session import create_spark

TRIGGER = os.getenv("STREAM_TRIGGER", "10 seconds")
MAX_OFFSETS_PER_TRIGGER = os.getenv("STREAM_MAX_OFFSETS_PER_TRIGGER", "5000")

STREAMS = {
    # query name           (Kafka topic,               Bronze table)
    "election_live":       (SETTINGS.kafka_topic,      "election_live"),
    "election_live_dlq":   (SETTINGS.kafka_dlq_topic,  "election_live_dlq"),
}


class ProgressLogger(StreamingQueryListener):
    """Prints one line per non-empty micro-batch (visible with docker compose logs)."""

    def onQueryStarted(self, event):
        print(f"[stream] started {event.name} (id={event.id})", flush=True)

    def onQueryProgress(self, event):
        p = event.progress
        if p.numInputRows:
            print(f"[stream] {p.name} batch={p.batchId} rows={p.numInputRows} "
                  f"input={p.inputRowsPerSecond:.1f}/s processed={p.processedRowsPerSecond:.1f}/s",
                  flush=True)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        print(f"[stream] terminated id={event.id} exception={event.exception}", flush=True)


def ensure_bronze_table(spark: SparkSession, path: str) -> None:
    """Create the Bronze table once, with its schema, partitioning and append-only flag."""
    (
        DeltaTable.createIfNotExists(spark)
        .location(path)
        .addColumns(BRONZE_KAFKA_SCHEMA)
        .partitionedBy("ingest_date")
        .property("delta.appendOnly", "true")
        .comment("Raw Kafka messages, as received. Immutable.")
        .execute()
    )


def header(name: str):
    """Value of one Kafka header as text (NULL when absent)."""
    return F.expr(f"CAST(element_at(filter(headers, h -> h.key = '{name}'), 1).value AS STRING)")


def kafka_to_bronze(spark: SparkSession, topic: str) -> DataFrame:
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", SETTINGS.kafka_bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")     # first start: read the whole topic
        .option("failOnDataLoss", "false")         # retention may delete old offsets
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
        .option("includeHeaders", "true")
        .load()
    )
    return raw.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_json"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"),
        header("nifi.received_ts").alias("nifi_received_ts"),
        header("dlq.reason").alias("dlq_reason"),
        F.current_timestamp().alias("ingestion_ts"),
        F.current_date().alias("ingest_date"),
        F.lit(f"kafka:{topic}").alias("source"),
    )


def main() -> int:
    spark = create_spark("stream-kafka-to-bronze")
    spark.streams.addListener(ProgressLogger())

    queries = []
    for name, (topic, table) in STREAMS.items():
        path = table_path(BRONZE, table)
        ensure_bronze_table(spark, path)
        queries.append(
            kafka_to_bronze(spark, topic)
            .writeStream.format("delta")
            .queryName(name)
            .outputMode("append")
            .partitionBy("ingest_date")
            .option("checkpointLocation", checkpoint_path(BRONZE, name))
            .trigger(processingTime=TRIGGER)
            .start(path)
        )
        print(f"[stream] {topic} -> {path}", flush=True)

    # Graceful stop on "docker compose stop" (SIGTERM) or Ctrl+C (SIGINT).
    # The wait loop uses a timeout so that Python can run the signal handler.
    stop = {"requested": False}

    def request_stop(signum, _frame):
        print(f"[stream] signal {signum}: stopping queries after the current batch", flush=True)
        stop["requested"] = True

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)

    while not stop["requested"]:
        try:
            if spark.streams.awaitAnyTermination(timeout=5):
                break  # a query ended: exit, Docker restarts us, checkpoints resume
        except Exception as exc:  # noqa: BLE001 - raised when a query failed
            print(f"[stream] query failed: {exc}", flush=True)
            break

    failed = [q.name for q in queries if not q.isActive and q.exception() is not None]
    for query in queries:
        if query.isActive:
            query.stop()
    spark.stop()
    if stop["requested"] and not failed:
        print("[stream] stopped cleanly", flush=True)
        return 0
    print("[stream] a query terminated unexpectedly, exiting with code 1", flush=True)
    return 1


if __name__ == "__main__":
    sys.exit(main())
