#!/usr/bin/env bash
# Chunk 10 acceptance test T16 (Streamlit: business indicators visible).
# Needs chunk 9 done: the warehouse holds the history and at least one published
# simulation run (make check9, or make dag-batch + a simulation + make dag-live).
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1

wait_healthy() {   # wait_healthy <service> <tries>
  local status="starting"
  for _ in $(seq 1 "$2"); do
    status=$(docker inspect -f '{{.State.Health.Status}}' "$(docker compose ps -q "$1")" 2>/dev/null || echo starting)
    [[ "$status" == "healthy" ]] && return 0
    sleep 5
  done
  echo "$1 is not healthy ($status): docker compose logs $1"; return 1
}

echo "1) .env and compose file"
bash scripts/env_update.sh
docker compose --profile live config --quiet

echo "2) Dashboard image + unit tests (indicators, SQL rules, 'waiting for data' without a database)"
docker compose build dashboard
docker compose run --rm -T --no-deps dashboard python -m unittest discover -s tests -v

echo "3) Start the dashboard"
docker compose up -d dashboard
wait_healthy dashboard 30
echo "   http://localhost:8501"

echo "4) The warehouse has something to show (chunk 9 checks, read-only role)"
docker compose run --rm -T spark python jobs/inspect_dw.py --require-live

echo "5) T16: every page rendered headless against the real warehouse"
docker compose exec -T dashboard python -m tests.smoke --require-data

echo "6) Live path: a new simulation reaches the dashboard without Airflow"
docker compose up -d silver-live
docker compose --profile live up -d gold-live publish-live
RUN_ID="check10-$(date -u +%Y%m%dT%H%M%S)"
docker compose run --rm -T producer \
  --run-id "$RUN_ID" --states DE RI --duration-minutes 1 --seed 23 --min-faults 3
set -a; source .env; set +a
rows=0
for i in $(seq 1 30); do
  rows=$(docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc \
         "SELECT count(*) FROM dw.fact_state_live WHERE run_id = '$RUN_ID'" 2>/dev/null | tr -d '\r ' || echo 0)
  [[ "${rows:-0}" -gt 0 ]] && break
  echo "   waiting for run $RUN_ID in PostgreSQL ($((i * 10)) s)..."
  sleep 10
done
[[ "${rows:-0}" -gt 0 ]] || { echo "run $RUN_ID never reached dw: docker compose --profile live logs gold-live publish-live"; exit 1; }
echo "   run $RUN_ID published: $rows state x snapshot rows"
docker compose exec -T dashboard python -m tests.smoke --require-data

echo
echo "Chunk 10: ALL TESTS PASSED  (open http://localhost:8501; run $RUN_ID is now the current run)"
echo "Stop the live services when you are done: docker compose --profile live stop gold-live publish-live"
