#!/bin/sh
# One-shot Kafka bootstrap (idempotent). Topics are created explicitly
# because automatic topic creation is disabled on the broker: a typo in a
# topic name then fails loudly instead of silently creating a new topic.
set -eu
KBIN=/opt/kafka/bin
BOOT="${KAFKA_BOOTSTRAP:-kafka:9092}"
TOPIC="${KAFKA_TOPIC:-election_results}"
DLQ="${KAFKA_DLQ_TOPIC:-election_results_dlq}"

# Live simulated results: 3 partitions keyed by county_fips (all updates of one
# county stay ordered in one partition), 7 days retention.
"$KBIN/kafka-topics.sh" --bootstrap-server "$BOOT" --create --if-not-exists \
  --topic "$TOPIC" --partitions 3 --replication-factor 1 \
  --config retention.ms=604800000 --config cleanup.policy=delete

# Dead-letter topic: messages that could not be routed (never silently dropped).
"$KBIN/kafka-topics.sh" --bootstrap-server "$BOOT" --create --if-not-exists \
  --topic "$DLQ" --partitions 1 --replication-factor 1 \
  --config retention.ms=1209600000

"$KBIN/kafka-topics.sh" --bootstrap-server "$BOOT" --describe
