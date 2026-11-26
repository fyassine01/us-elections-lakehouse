#!/usr/bin/env bash
# Chunk 7 acceptance tests T10 (Gold / Spark SQL) and T11 (Lambda reconciliation).
# Needs chunks 1-5 in place: make up-core, NiFi flows started, make up-stream,
# and the batch Silver tables (make silver-batch).
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1

echo "1) Unit tests (Silver rules + Gold SQL)"
docker compose run --rm -T --no-deps spark python -m unittest discover -s tests -v

echo "2) Batch layer: Silver -> Gold"
docker compose run --rm -T spark python jobs/gold_batch.py

echo "3) Speed layer: short simulation -> Silver -> Gold live + reconciliation"
RUN_ID="check7-$(date -u +%Y%m%dT%H%M%S)"
docker compose run --rm -T producer \
  --run-id "$RUN_ID" --states DE RI --duration-minutes 1 --seed 17 --min-faults 7
echo "   waiting 40 s for NiFi -> Kafka -> Bronze..."
sleep 40
docker compose stop silver-live gold-live 2>/dev/null || true   # one writer at a time
docker compose run --rm -T spark python jobs/silver_live.py --once
docker compose run --rm -T spark python jobs/gold_live.py --run-id "$RUN_ID"

echo "4) Checks"
docker compose run --rm -T spark python jobs/inspect_gold.py --run-id "$RUN_ID" --strict

echo "5) Spark SQL demo queries"
docker compose run --rm -T spark python jobs/gold_sql.py --run-id "$RUN_ID" \
  --query 02_flips_and_close_states 07_reconciliation_summary

echo
echo "Reconciliation report: reports/reconciliation/${RUN_ID}.md"
echo "Chunk 7: ALL TESTS PASSED"
echo "(restart the live services if you use them: docker compose up -d silver-live; make up-gold-live)"
