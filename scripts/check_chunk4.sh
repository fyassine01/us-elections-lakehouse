#!/usr/bin/env bash
# Chunk 4 acceptance test T06: simulator -> NiFi -> Kafka -> Spark Structured Streaming -> Bronze.
# Needs: make up, make up-nifi (LIVE_TO_KAFKA started), MEDSL file in data/raw/medsl/.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1

RUN_ID="check4-$(date -u +%Y%m%dT%H%M%S)"

echo "1) Streaming job"
docker compose up -d stream-bronze
sleep 5
docker compose ps stream-bronze

echo "2) Short simulation: Delaware + Rhode Island, 1 minute, at least 7 of each fault type"
docker compose run --rm producer \
  --run-id "$RUN_ID" --states DE RI --duration-minutes 1 --seed 7 --min-faults 7

echo "3) Waiting 40 s for NiFi + a few streaming triggers..."
sleep 40

echo "4) Inspecting Bronze"
docker compose run --rm -T spark python jobs/inspect_bronze_live.py --run-id "$RUN_ID"
