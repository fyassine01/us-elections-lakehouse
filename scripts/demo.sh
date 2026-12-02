#!/usr/bin/env bash
# Guided live demo of the US Elections Lakehouse (Lambda + Medallion): ~45 min, ~25 min with --quick
# (measured on a 16 GB laptop, platform already running; the 18-test campaign alone takes ~17 min).
# Author: Yassine FARAH
#
#   bash scripts/demo.sh                 # interactive: press Enter between steps
#   bash scripts/demo.sh --auto          # no pauses (rehearsal / recording)
#   bash scripts/demo.sh --list          # the steps
#   bash scripts/demo.sh --from 6        # resume at a step (number or name)
#   bash scripts/demo.sh --only platform # one step only (e.g. start everything 10 min before)
#   bash scripts/demo.sh --quick         # ~25 min: 3-min night, shows the last acceptance report
#   bash scripts/demo.sh --with-batch    # ALSO re-run the full batch DAG live (+20-25 min)
#   DEMO_MINUTES=3 bash scripts/demo.sh  # shorter election night (default 5 minutes)
#
# Needs the platform built ONCE before (60-90 min): bash scripts/run_all.sh
# The demo starts the services, shows every layer on real data, simulates an
# election night in 7 swing states and ends with the 18 acceptance tests.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1

LAKE="bash scripts/lake.sh"
# a real interpreter, not the Windows Store "python3" alias (which only prints an error)
PY="python3"; python3 -c "import sys" >/dev/null 2>&1 || PY="python"
AUTO=0; FROM=1; ONLY=""; WITH_BATCH=0; QUICK=0
MINUTES="${DEMO_MINUTES:-}"
RUN_ID="demo-$(date -u +%Y%m%dT%H%M%S)"
STEPS=(check platform sources ingestion batch quality live ml governance acceptance)

# ------------------------------------------------------------------ helpers
title() { printf '\n\033[1;36m================================================================\n  STEP %s/%s - %s\n================================================================\033[0m\n' "$1" "${#STEPS[@]}" "$2"; }
say()   { printf '\033[1;33m  > %s\033[0m\n' "$*"; }          # what to tell the jury
info()  { printf '    %s\n' "$*"; }
warn()  { printf '\033[31m    ! %s\033[0m\n' "$*"; }   # a check failed: say it, keep the demo going
die()   { printf '\033[31m%s\033[0m\n' "$*" >&2; exit 1; }
pause() { [[ $AUTO -eq 1 ]] && return 0; printf '\n'; read -r -p "  [Enter] next step   (Ctrl-C to stop, resume with --from $1) " _; }
open_url() {   # open a page in the default browser (Windows Git Bash, WSL, Linux, macOS)
  info "open: $1"
  [[ $AUTO -eq 1 ]] && return 0
  if command -v cmd.exe >/dev/null 2>&1; then cmd.exe /c start "" "$1" >/dev/null 2>&1 || true
  elif command -v xdg-open >/dev/null 2>&1; then xdg-open "$1" >/dev/null 2>&1 || true
  elif command -v open >/dev/null 2>&1; then open "$1" >/dev/null 2>&1 || true; fi
}
psql_dw() { docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -P pager=off -c "$1"; }
psql_af() { docker compose exec -T postgres psql -U "$POSTGRES_USER" -d airflow -P pager=off -c "$1"; }
wait_healthy() {   # wait_healthy <service> <minutes> [profile]
  local cid status=starting
  for _ in $(seq 1 $(( $2 * 6 ))); do
    cid=$(docker compose ${3:+--profile $3} ps -q "$1" 2>/dev/null | tr -d '\r' || true)
    status=$(docker inspect -f '{{.State.Health.Status}}' "$cid" 2>/dev/null | tr -d '\r' || echo starting)
    [[ "$status" == healthy ]] && { info "$1: healthy"; return 0; }
    sleep 10
  done
  die "$1 is not healthy after $2 min ($status): bash scripts/lake.sh logs $1"
}
index_of() { local i; for i in "${!STEPS[@]}"; do [[ "${STEPS[$i]}" == "$1" ]] && { echo $((i + 1)); return; }; done
             [[ "$1" =~ ^[0-9]+$ ]] && echo "$1" || die "unknown step $1 (see --list)"; }

while [[ $# -gt 0 ]]; do
  case "$1" in
    --auto) AUTO=1; shift ;;
    --with-batch) WITH_BATCH=1; shift ;;
    --from) FROM=$(index_of "$2"); shift 2 ;;
    --only) ONLY=$(index_of "$2"); shift 2 ;;
    --quick) QUICK=1; shift ;;
    --list) for i in "${!STEPS[@]}"; do echo "$((i + 1)). ${STEPS[$i]}"; done; exit 0 ;;
    *) die "usage: $0 [--auto] [--quick] [--with-batch] [--from STEP | --only STEP] [--list]" ;;
  esac
done
[[ -f .env ]] || die ".env is missing: run bash scripts/run_all.sh once (it creates .env and builds everything)"
set -a; source .env; set +a
[[ -n "$MINUTES" ]] || { [[ $QUICK -eq 1 ]] && MINUTES=3 || MINUTES=5; }

# The live publisher already feeds the dashboard during the demo: pause the
# 10-minute refresh_serving DAG so it does not start Spark jobs in the middle
# of the show, and restore it whatever happens (Ctrl-C included).
AF="docker compose --profile orchestration exec -T airflow-scheduler airflow"
PAUSED_REFRESH=0
pause_refresh() {
  [[ -n "$(docker compose --profile orchestration ps -q airflow-scheduler 2>/dev/null | tr -d '
')" ]] || return 0
  $AF dags pause refresh_serving >/dev/null 2>&1 && PAUSED_REFRESH=1 && info "(refresh_serving DAG paused during the demo)"
}
restore_refresh() { [[ $PAUSED_REFRESH -eq 1 ]] && $AF dags unpause refresh_serving >/dev/null 2>&1 && echo "    (refresh_serving DAG unpaused)"; return 0; }
trap restore_refresh EXIT

# ------------------------------------------------------------------ steps
step_check() {
  say "Everything runs locally in Docker: no cloud, every port bound to 127.0.0.1."
  docker info >/dev/null 2>&1 || die "Docker is not running: start Docker Desktop"
  info "Docker $(docker version --format '{{.Server.Version}}' | tr -d '\r'), memory for containers: $(( $(docker info --format '{{.MemTotal}}' | tr -d '\r') / 1024 / 1024 / 1024 )) GB"
  local img missing=0
  for img in elections-spark:3.5.1-delta3.2.0 elections-airflow:2.9.3; do
    if docker image inspect "$img" >/dev/null 2>&1; then info "image $img: present"; else info "image $img: MISSING"; missing=1; fi
  done
  [[ $missing -eq 0 ]] || die "Build the platform once first: bash scripts/run_all.sh (60-90 min)"
  [[ -f data/raw/medsl/countypres_2000-2024.csv ]] || die "MEDSL data missing: bash scripts/lake.sh data"
}

step_platform() {
  say "Lambda architecture: a BATCH layer (history) and a SPEED layer (election night) on a Medallion lake."
  info "Starting all 19 services (live Docker Compose status)..."
  docker compose \
    --profile ingestion \
    --profile live \
    --profile orchestration \
    --profile monitoring \
    --profile monitoring-system \
    up -d
  if [[ -t 0 ]]; then while IFS= read -r -t 0.1 -n 256 _ 2>/dev/null; do :; done || true; fi
  wait_healthy postgres 3; wait_healthy kafka 3; wait_healthy minio 3
  wait_healthy nifi 6 ingestion; wait_healthy mlflow 3
  wait_healthy airflow-webserver 5 orchestration; wait_healthy dashboard 3; wait_healthy grafana 3 monitoring
  "$PY" scripts/setup_nifi_flows.py --metrics-only >/dev/null     || info "NiFi metrics task not set (Grafana will show nifi DOWN)"
  if [[ -t 0 ]]; then while IFS= read -r -t 0.1 -n 256 _ 2>/dev/null; do :; done || true; fi
  [[ -n "$ONLY" ]] || pause_refresh
  docker compose --profile '*' ps --format 'table {{.Service}}\t{{.Status}}' | grep -v -- '-init'
  cat <<'EOF'

    Dashboard  http://localhost:8501        Airflow   http://localhost:8080
    MLflow     http://localhost:5000        Grafana   http://localhost:3001
    NiFi       https://localhost:8443/nifi  MinIO     http://localhost:9001
EOF
}

step_sources() {
  say "Two real public sources, pinned and verified: MIT Election Lab (MEDSL) and the US Census ACS."
  "$PY" - <<'EOF'
import json
m = json.load(open("data/raw/_manifest.json", encoding="utf-8"))
for path, e in m.items():
    if "synthetic" in path:
        continue
    size = e.get("size_bytes") or e.get("bytes") or 0
    sha = (e.get("sha256") or "")[:16]
    src = e.get("source") or e.get("url") or ""
    print(f"    {path:<45} {size/1e6:7.1f} MB  sha256 {sha}...  {str(src)[:60]}")
EOF
  say "Every raw file has a provenance record (checksum, source, date): data/raw/_manifest.json"
  info "Profiling reports: reports/profiling/ (94,151 MEDSL rows; national totals within 0.22 % of the FEC)"
}

step_ingestion() {
  say "Apache NiFi ingests the batch files, the Census API and the live HTTP feed into Kafka."
  say "Invalid JSON goes to a dead-letter topic instead of being lost."
  open_url "https://localhost:8443/nifi"
  $LAKE nifi-test
}

step_batch() {
  say "Batch layer, orchestrated by Airflow: Bronze -> Silver -> Great Expectations -> Gold -> MLlib -> PostgreSQL."
  open_url "http://localhost:8080"
  if [[ $WITH_BATCH -eq 1 ]]; then
    info "Running the full batch_pipeline DAG now (20-25 minutes)..."
    local run="demo__$(date -u +%Y%m%dT%H%M%S)" state=""
    docker compose --profile orchestration exec -T airflow-scheduler airflow dags unpause batch_pipeline >/dev/null
    docker compose --profile orchestration exec -T airflow-scheduler airflow dags trigger batch_pipeline -r "$run" >/dev/null
    for _ in $(seq 1 120); do
      state=$(docker compose exec -T postgres psql -U "$POSTGRES_USER" -d airflow -tAc \
              "SELECT state FROM dag_run WHERE run_id = '$run'" | tr -d '\r ')
      [[ "$state" == success ]] && break
      [[ "$state" == failed ]] && die "batch_pipeline failed: Airflow UI > batch_pipeline > Grid"
      sleep 30
    done
    info "batch_pipeline: $state"
  fi
  info "Last runs of the batch DAG:"
  psql_af "SELECT run_id, state, to_char(start_date,'YYYY-MM-DD HH24:MI') AS started,
                  round(extract(epoch FROM end_date - start_date)/60) AS minutes
           FROM dag_run WHERE dag_id = 'batch_pipeline' ORDER BY id DESC LIMIT 3"
  say "Gold layer, Spark SQL: votes per state and election, flips and close states."
  $LAKE gold-sql --query 01_votes_by_state_year 02_flips_and_close_states --rows 12 2>&1 \
    | grep -vE '^ Container|WARN|setLogLevel|log level'
}

step_quality() {
  say "Two quality layers: Spark rules on 100 % of the rows (barrier + quarantine), then Great Expectations reports."
  info "Latest Great Expectations results (the quarantine suite MUST fail: negative control):"
  psql_dw "SELECT suite, rows_validated AS rows, successful || '/' || evaluated AS expectations,
                  success, expected_success, outcome_ok FROM dw.v_gx_latest ORDER BY suite"
  open_url "$(pwd -W 2>/dev/null || pwd)/reports/gx/gx/uncommitted/data_docs/local_site/index.html"
}

step_live() {
  say "Speed layer: an election night replayed in 7 swing states (AZ GA MI NV NC PA WI), run $RUN_ID."
  say "The simulator injects 7 kinds of corrupted events on purpose: they must end in quarantine."
  open_url "http://localhost:8501"
  open_url "http://localhost:3001"
  info "Simulation: $MINUTES minutes (watch the dashboard update)..."
  $LAKE simulate-swing --run-id "$RUN_ID" --duration-minutes "$MINUTES" 2>&1 | grep -vE '^ Container' | tail -6
  info "Letting Silver live, Gold live and the publisher catch up (90 s)..."
  sleep 90
  # refresh_serving is paused during the demo: score the run with the registered
  # model ourselves, then publish it (predictions included) to the warehouse.
  info "Scoring the run with the registered MLlib model, then publishing it to PostgreSQL..."
  $LAKE predict-live --run-id "$RUN_ID" 2>&1 | grep -E '^\[|scored|rows' | tail -3 || true
  $LAKE publish-dw --scope live --run-id "$RUN_ID" 2>&1 | grep -E '^\[|published|rows' | tail -3 || true
  info "Live state per swing state in the warehouse:"
  psql_dw "SELECT * FROM dw.v_state_live_latest ORDER BY 1 LIMIT 10" || true
  $LAKE inspect-dw --require-live 2>&1 | grep -E 'PASS|FAIL|checks passed' || warn "some checks FAILED (see the [FAIL] lines): the demo goes on"
}

step_ml() {
  say "Spark MLlib predicts which states flip; features use ONLY previous elections (no leakage)."
  say "Every training is tracked in MLflow, the best model is registered and scores the live run."
  open_url "http://localhost:5000"
  $LAKE inspect-ml --run-id "$RUN_ID" 2>&1 | grep -E 'PASS|FAIL|AUC|checks passed|T1[23]' || warn "some checks FAILED (see the [FAIL] lines): the demo goes on"
}

step_governance() {
  say "Governance: data catalogue + lineage, least privilege, GDPR checks, governed deletion."
  $LAKE governance 2>&1 | grep -E 'PASS|FAIL|G[1-8]|checks' || warn "some checks FAILED (see the [FAIL] lines): the demo goes on"
  info "Catalogue and lineage: docs/data_catalog.md, docs/lineage.md"
}

step_acceptance() {
  say "Final campaign: the 18 acceptance tests T01-T18 on the running platform."
  if [[ $QUICK -eq 1 ]]; then
    local rep; rep=$(ls -td reports/acceptance/*/ 2>/dev/null | head -1)
    [[ -n "$rep" && -f "${rep}acceptance.md" ]] || die "no acceptance report yet: bash scripts/lake.sh acceptance"
    info "Last full campaign (quick mode does not re-run it, ~30 min here): ${rep}acceptance.md"
    grep -E '^- Result|^[|] *T[0-9]{2}' "${rep}acceptance.md" || cat "${rep}acceptance.md"
    return 0
  fi
  $LAKE acceptance "$RUN_ID" 2>&1 | grep -vE '^ Container'
  local last; last=$(ls -td reports/acceptance/*/ 2>/dev/null | head -1)
  info "Evidence table for the report: ${last}acceptance.md"
}

# ------------------------------------------------------------------ main
started=$SECONDS
for i in "${!STEPS[@]}"; do
  n=$((i + 1))
  if [[ -n "$ONLY" ]]; then [[ $n -eq $ONLY ]] || continue; else (( n >= FROM )) || continue; fi
  title "$n" "${STEPS[$i]}"
  "step_${STEPS[$i]}"
  [[ -z "$ONLY" && $n -lt ${#STEPS[@]} ]] && pause "$((n + 1))"
done
printf '\n\033[1;32m  Demo finished in %s min (simulation run %s).\033[0m\n' "$(( (SECONDS - started) / 60 ))" "$RUN_ID"
