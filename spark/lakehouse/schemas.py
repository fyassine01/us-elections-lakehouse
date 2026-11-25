"""Explicit schemas. Spark never infers a schema in this project: an inferred
schema changes silently when the data changes, an explicit one fails loudly."""
from pyspark.sql.types import (
    BooleanType, DateType, DoubleType, IntegerType, LongType, StringType,
    StructField, StructType, TimestampType,
)

# Bronze table fed by Kafka (bronze/election_live and bronze/election_live_dlq).
# The payload stays as raw text (raw_json): Bronze = exactly what was received.
BRONZE_KAFKA_SCHEMA = StructType([
    StructField("kafka_key", StringType()),
    StructField("raw_json", StringType()),
    StructField("kafka_topic", StringType()),
    StructField("kafka_partition", IntegerType()),
    StructField("kafka_offset", LongType()),
    StructField("kafka_ts", TimestampType()),
    StructField("nifi_received_ts", StringType()),
    StructField("dlq_reason", StringType()),
    StructField("ingestion_ts", TimestampType()),
    StructField("ingest_date", DateType()),
    StructField("source", StringType()),
])

# Live event payload (contract shared with nifi/schemas/election_event.schema.json
# and producer/simulator.py). Used by Silver (chunk 5) to parse raw_json.
# Numbers are read as LONG/DOUBLE so that a negative or huge value is parsed
# and then REJECTED by a rule, instead of silently becoming NULL.
LIVE_EVENT_SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("event_id", StringType()),
    StructField("event_ts", StringType()),        # ISO-8601 text, cast in Silver
    StructField("election_year", IntegerType()),
    StructField("update_seq", IntegerType()),
    StructField("state_po", StringType()),
    StructField("county_fips", StringType()),
    StructField("county_name", StringType()),
    StructField("votes_dem", LongType()),
    StructField("votes_rep", LongType()),
    StructField("votes_other", LongType()),
    StructField("total_votes_counted", LongType()),
    StructField("expected_total_votes", LongType()),
    StructField("expected_reliable", BooleanType()),
    StructField("pct_reporting", DoubleType()),
    StructField("source", StringType()),
    StructField("is_simulated", BooleanType()),
    StructField("injected_fault", StringType()),  # only on simulator-corrupted events
])
