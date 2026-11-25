#!/usr/bin/env bash
# Chunk 5 acceptance test T08 (Silver quality: valid rows and quarantine are distinct).
# Needs chunks 1-4 running: make up, make up-nifi (flows started), make up-stream.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1

echo "1) Unit tests of the rules"
docker compose run --rm --no-deps -T spark python -m unittest discover -s tests -v

echo "2) Batch layer: landing -> Bronze -> Silver"
docker compose up -d --wait postgres minio kafka
docker compose run --rm --no-deps -T spark python jobs/bronze_history.py
docker compose run --rm --no-deps -T spark python jobs/bronze_census.py
docker compose run --rm --no-deps -T spark python jobs/silver_history.py
docker compose run --rm --no-deps -T spark python jobs/silver_census.py

echo "3) Speed layer: short simulation, then Silver catch-up"
docker compose up -d stream-bronze
RUN_ID="check5-$(date -u +%Y%m%dT%H%M%S)"
docker compose run --rm --no-deps -T producer \
  --run-id "$RUN_ID" --states DE RI --duration-minutes 1 --seed 11 --min-faults 7
echo "   waiting 40 s for NiFi -> Kafka -> Bronze..."
sleep 40
docker compose stop silver-live 2>/dev/null || true   # one consumer of the checkpoint at a time
docker compose run --rm --no-deps -T spark python jobs/silver_live.py --once

echo "4) Checks"
docker compose run --rm --no-deps -T spark python jobs/inspect_silver.py --run-id "$RUN_ID"
