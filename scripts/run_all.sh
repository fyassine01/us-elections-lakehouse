#!/usr/bin/env bash
# End-to-end build of the whole platform, from an empty machine to 18/18 tests (chunk 12, guide section 17).
#
#   bash scripts/run_all.sh                 # make run-all            (everything, in order)
#   bash scripts/run_all.sh --list          # the steps and their numbers
#   bash scripts/run_all.sh --from batch    # resume at a step (name or number) after a fix
#   bash scripts/run_all.sh --only live     # one step only
#
# Each step is idempotent: re-running a finished step does no harm. Budget: 60-90
# minutes the first time (image builds, downloads, batch DAG), 16 GB RAM recommended.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1

LAKE="bash scripts/lake.sh"
PY="python3"; python3 -c "import sys" >/dev/null 2>&1 || PY="python"

STEPS=(prereq env build core data nifi stream orchestration batch serving live governance acceptance)
FROM=1; ONLY=""
log() { printf '\n\033[1;36m==> [%s] %s\033[0m\n' "$(date +%H:%M:%S)" "$*"; }
die() { printf '\033[31m%s\033[0m\n' "$*" >&2; exit 1; }
pause() { printf '\n\033[33m%s\033[0m\n' "$1"; read -r -p "Press Enter when done (Ctrl-C to stop; resume later with --from $2)... " _; }
index_of() { local i; for i in "${!STEPS[@]}"; do [[ "${STEPS[$i]}" == "$1" ]] && { echo $((i + 1)); return; }; done
             [[ "$1" =~ ^[0-9]+$ ]] && echo "$1" || die "unknown step $1 (see --list)"; }

while [[ $# -gt 0 ]]; do
  case "$1" in
    --list) for i in "${!STEPS[@]}"; do echo "$((i + 1)). ${STEPS[$i]}"; done; exit 0 ;;
    --from) FROM=$(index_of "$2"); shift 2 ;;
    --only) ONLY=$(index_of "$2"); shift 2 ;;
    *) die "usage: $0 [--list] [--from STEP] [--only STEP]" ;;
  esac
done

AF="docker compose --profile orchestration exec -T airflow-scheduler airflow"

wait_healthy() {   # wait_healthy <service> <minutes> [profile]
  local cid status="starting"
  for _ in $(seq 1 $(( $2 * 6 ))); do
    cid=$(docker compose ${3:+--profile $3} ps -q "$1" 2>/dev/null | tr -d '\r' || true)
    status=$(docker inspect -f '{{.State.Health.Status}}' "$cid" 2>/dev/null | tr -d '\r' || echo starting)
    [[ "$status" == healthy ]] && { echo "   $1 healthy"; return 0; }
    sleep 10
  done
  die "$1 is not healthy after $2 min ($status): docker compose logs $1"
}

run_dag() {        # run_dag <dag_id> <max minutes>: trigger with our own run id and wait for its end
  local run_id="run_all__$(date -u +%Y%m%dT%H%M%S)" state=""
  $AF dags unpause "$1" >/dev/null
  $AF dags trigger "$1" -r "$run_id" >/dev/null
  echo "   triggered $1 ($run_id), waiting up to $2 min (watch it on http://localhost:8080)"
  for _ in $(seq 1 $(( $2 * 2 ))); do
    state=$($AF dags list-runs -d "$1" -o json 2>/dev/null | "$PY" -c '
import json, sys
runs = json.load(sys.stdin)
print(next((r["state"] for r in runs if r["run_id"] == sys.argv[1]), "unknown"))' "$run_id" | tr -d '\r' || echo unknown)
    case "$state" in
      success) echo "   $1: success"; return 0 ;;
      failed)  die "$1 FAILED: open the Grid view in Airflow to see which task, fix, then --from $CURRENT" ;;
    esac
    sleep 30
  done
  die "$1 still '$state' after $2 minutes"
}

# ------------------------------------------------------------------ steps
step_prereq() {
  command -v docker >/dev/null || die "Docker is missing (Docker Desktop with WSL2 on Windows)"
  docker compose version >/dev/null || die "Docker Compose v2 is missing"
  "$PY" -c "import sys" >/dev/null 2>&1 || die "python3 / python is missing on the host (scripts/*.py)"
  command -v curl >/dev/null || die "curl is missing"
  local mem; mem=$(docker info --format '{{.MemTotal}}' 2>/dev/null | tr -d '\r' || echo 0)
  echo "   Docker $(docker version --format '{{.Server.Version}}' | tr -d '\r'), memory for containers: $((mem / 1024 / 1024 / 1024)) GB"
  (( mem >= 12 * 1024 * 1024 * 1024 )) || echo "   WARNING: under 12 GB for Docker; run fewer services at once (guide section 19)"
}

step_env() {
  [[ -f .env ]] || $LAKE env
  bash scripts/env_update.sh
  chmod 600 .env 2>/dev/null || true
}

step_build() {
  $LAKE config
  docker compose --profile '*' build
}

step_core() {
  $LAKE up
  wait_healthy postgres 3; wait_healthy kafka 3; wait_healthy minio 3
  $LAKE db-migrate
  bash scripts/check_chunk1.sh
}

step_data() {
  $LAKE data-medsl
  $LAKE data-census || echo "   Census API failed: the NiFi CENSUS_API flow can fetch it, or make data-synthetic (marked synthetic)"
  $LAKE profile
}

step_nifi() {
  $LAKE up-nifi
  wait_healthy nifi 6 ingestion
  if [[ -f scripts/setup_nifi_flows.py ]]; then
    $LAKE nifi-setup
  else
    pause "MANUAL STEP (once): open https://localhost:8443/nifi, log in with NIFI_USERNAME / NIFI_PASSWORD from .env,
then create or upload the three process groups BATCH_FILES, CENSUS_API and LIVE_TO_KAFKA
(nifi/flows/*.json, see nifi/README.md)
and START all three. BATCH_FILES then lands data/raw/* in s3://bronze/landing/." nifi
  fi
  bash scripts/check_chunk3.sh
}

step_stream() {
  $LAKE up-stream
  $LAKE up-silver-live
}

step_orchestration() {
  $LAKE up-mlflow
  wait_healthy mlflow 3
  $LAKE up-airflow
  wait_healthy airflow-webserver 5 orchestration
}

step_batch() {
  run_dag batch_pipeline 60          # Bronze -> Silver -> GX -> Gold -> MLlib/MLflow -> PostgreSQL (T14)
}

step_serving() {
  $LAKE up-dashboard
  $LAKE up-monitoring
  wait_healthy grafana 3 monitoring
}

step_live() {
  $LAKE up-live-serving
  echo "   simulation swing2020: 7 swing states, 5 minutes (watch http://localhost:8501 and http://localhost:3001)"
  $LAKE simulate-swing
  echo "   letting silver-live, gold-live and publish-live catch up (90 s)"
  sleep 90
  run_dag refresh_serving 20         # Gold live -> predictions -> PostgreSQL in one transaction
}

step_governance() {
  $LAKE catalog
  $LAKE governance
}

step_acceptance() {
  bash scripts/acceptance.sh swing2020
}

# ------------------------------------------------------------------ main
started=$SECONDS
for i in "${!STEPS[@]}"; do
  n=$((i + 1)); CURRENT="${STEPS[$i]}"
  if [[ -n "$ONLY" ]]; then [[ $n -eq $ONLY ]] || continue; else (( n >= FROM )) || continue; fi
  log "step $n/${#STEPS[@]}: $CURRENT"
  "step_$CURRENT"
done
log "done in $(( (SECONDS - started) / 60 )) min"
cat <<'EOF'
   Dashboard  http://localhost:8501      Grafana  http://localhost:3001
   Airflow    http://localhost:8080      MLflow   http://localhost:5000
   NiFi       https://localhost:8443/nifi MinIO   http://localhost:9001
   Evidence   reports/acceptance/<time>/acceptance.md
EOF
