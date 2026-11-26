#!/usr/bin/env bash
# Chunk 9 acceptance tests T14 (Airflow orchestration) and T15 (PostgreSQL warehouse).
# Needs chunks 1-8 in place: make up-core, NiFi flows started, make up-stream,
# the landing files of chunk 2/3 in MinIO, and the MLflow image (chunk 8).
# The batch DAG runs the WHOLE batch layer, so allow 20-40 minutes on a laptop.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
DC="docker compose --profile orchestration"

wait_healthy() {   # wait_healthy <service> <tries>
  local status="starting"
  for _ in $(seq 1 "$2"); do
    status=$(docker inspect -f '{{.State.Health.Status}}' "$($DC ps -q "$1")" 2>/dev/null || echo starting)
    [[ "$status" == "healthy" ]] && return 0
    sleep 5
  done
  echo "$1 is not healthy ($status): $DC logs $1"; return 1
}

wait_dag_run() {   # wait_dag_run <dag_id> <logical date> <max minutes>
  local state="queued"
  for _ in $(seq 1 $(( $3 * 2 ))); do
    state=$($DC exec -T postgres psql -U "${POSTGRES_USER:-lakehouse}" -d airflow -tAc \
      "SELECT state FROM dag_run WHERE dag_id = '$1' AND execution_date = '$2'::timestamptz ORDER BY id DESC LIMIT 1" 2>/dev/null | tr -d '\r ' || true)
    case "$state" in
      success) echo "   $1: success"; return 0 ;;
      failed)  echo "   $1: FAILED. Open http://localhost:8080 (Grid view) to see which task."; return 1 ;;
    esac
    sleep 30
  done
  echo "   $1 still '$state' after $3 minutes"; return 1
}

echo "1) .env keys and warehouse migration (40-serving-runs.sql)"
bash scripts/env_update.sh
for key in AIRFLOW_ADMIN_PASSWORD AIRFLOW_SECRET_KEY AIRFLOW_FERNET_KEY SPARK_RUNNER_TOKEN; do
  grep -qE "^${key}=.+" .env || { echo "   $key is empty in .env"; exit 1; }
done
bash scripts/lake.sh db-migrate

echo "2) Unit tests in the Spark image (rules, Gold SQL, ML, job runner)"
docker compose run --rm -T --no-deps spark python -m unittest discover -s tests -v

echo "3) Orchestration services: job runner, Airflow init/webserver/scheduler, MLflow"
$DC up -d --build mlflow spark-runner airflow-init airflow-webserver airflow-scheduler
wait_healthy mlflow 40
wait_healthy spark-runner 40
wait_healthy airflow-webserver 60
wait_healthy airflow-scheduler 60
echo "   Airflow UI: http://localhost:8080  (user from AIRFLOW_ADMIN_USER in .env)"

echo "4) DAG integrity (T14a): unit tests inside the Airflow image + import errors"
$DC run --rm -T --no-deps airflow-scheduler python -m unittest discover -s /opt/airflow/tests -v
errors=$($DC exec -T airflow-scheduler airflow dags list-import-errors 2>/dev/null || true)
if grep -q "\.py" <<<"$errors"; then echo "$errors"; exit 1; fi
$DC exec -T airflow-scheduler airflow pools get spark

echo "5) T14: run batch_pipeline end to end (Bronze -> Silver -> GX -> Gold -> MLlib -> PostgreSQL)"
set -a; source .env; set +a
EXISTING_BATCH=$($DC exec -T postgres psql -U "${POSTGRES_USER:-lakehouse}" -d airflow -tAc \
  "SELECT to_char(execution_date AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS+00:00') FROM dag_run WHERE dag_id = 'batch_pipeline' AND state IN ('running', 'queued') ORDER BY id DESC LIMIT 1" 2>/dev/null | tr -d '\r ' || true)
$DC exec -T airflow-scheduler airflow dags unpause batch_pipeline
if [[ -n "$EXISTING_BATCH" ]]; then
  BATCH_DATE="$EXISTING_BATCH"
  echo "   attaching to in-progress batch_pipeline ($BATCH_DATE)"
else
  BATCH_DATE=$(date -u +%Y-%m-%dT%H:%M:%S+00:00)
  $DC exec -T airflow-scheduler airflow dags trigger batch_pipeline -e "$BATCH_DATE"
fi
wait_dag_run batch_pipeline "$BATCH_DATE" 90

echo "6) Speed layer: short simulation -> Bronze -> Silver live (the stream is NOT driven by Airflow)"
RUN_ID="check9-$(date -u +%Y%m%dT%H%M%S)"
docker compose run --rm -T producer \
  --run-id "$RUN_ID" --states DE RI --duration-minutes 1 --seed 17 --min-faults 7
echo "   waiting 40 s for NiFi -> Kafka -> Bronze..."
sleep 40
docker compose stop silver-live gold-live 2>/dev/null || true   # one writer at a time
docker compose run --rm -T spark python jobs/silver_live.py --once

echo "7) T14/T15: refresh_serving (Gold live -> predictions -> PostgreSQL, one transaction)"
LIVE_DATE=$(date -u +%Y-%m-%dT%H:%M:%S+00:00)
$DC exec -T airflow-scheduler airflow dags unpause refresh_serving
$DC exec -T airflow-scheduler airflow dags trigger refresh_serving -e "$LIVE_DATE"
wait_dag_run refresh_serving "$LIVE_DATE" 30

echo "8) T15: warehouse checks with the READ-ONLY role"
docker compose run --rm -T spark python jobs/inspect_dw.py --require-live

echo
echo "Chunk 9: ALL TESTS PASSED  (run $RUN_ID published; Airflow http://localhost:8080)"
echo "refresh_serving stays unpaused: it re-publishes every 10 min, only when Silver live changed."
