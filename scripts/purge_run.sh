#!/usr/bin/env bash
# Governed purge of one simulation run (chunk 12). Called by:
#   make purge-run run=<id> [dry=1] [bronze=1]
#   bash scripts/lake.sh purge-run --run-id <id> [--dry-run] [--include-bronze]
#
#   1. dry run: counts only, nothing stopped, nothing deleted
#   2. otherwise: asks for confirmation, stops the live writers that are running,
#      pauses the refresh_serving DAG, runs spark/jobs/purge_run.py, then restores
#      exactly what was running or unpaused before (even if the purge fails)
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1

RUN=""; DRY=""; BRONZE=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --run-id) RUN="${2:?}"; shift 2 ;;
    --dry-run) DRY="1"; shift ;;
    --include-bronze) BRONZE="1"; shift ;;
    *)
      if [[ -z "$RUN" ]]; then RUN="$1"
      elif [[ -z "$DRY" && "$1" == "1" ]]; then DRY="1"
      elif [[ -z "$BRONZE" && "$1" == "1" ]]; then BRONZE="1"
      fi
      shift ;;
  esac
done
[[ -n "$RUN" ]] || { echo "usage: purge_run.sh <run_id> [dry] [bronze]"; exit 1; }
[[ "$RUN" =~ ^[A-Za-z0-9_.-]{1,80}$ ]] || { echo "invalid run id: $RUN"; exit 1; }

JOB=(docker compose run --rm -T -e PURGE_OPERATOR="${USER:-${USERNAME:-unknown}}" spark python jobs/purge_run.py --run-id "$RUN")
if [[ -n "$BRONZE" ]]; then JOB+=(--include-bronze); fi

if [[ -n "$DRY" ]]; then
  "${JOB[@]}" --dry-run
  exit 0
fi

echo "This deletes simulation run '$RUN' from Silver, Gold, the warehouse and data/export$( [[ -n "$BRONZE" ]] && echo ', and its raw messages in Bronze')."
read -r -p "Type the run id to confirm: " answe
[[ "$answer" == "$RUN" ]] || { echo "not confirmed, nothing deleted"; exit 1; }

WRITERS=(stream-bronze silver-live gold-live publish-live)
running=$(docker compose --profile live ps --services --status running 2>/dev/null | tr -d '\r' || true)
stopped=()
for s in "${WRITERS[@]}"; do if grep -qx "$s" <<<"$running"; then stopped+=("$s"); fi; done

AF="docker compose --profile orchestration exec -T airflow-scheduler airflow"
dag_was_active=""
if grep -qx airflow-scheduler <<<"$(docker compose --profile orchestration ps --services --status running 2>/dev/null | tr -d '\r')"; then
  paused=$($AF dags list -o json 2>/dev/null | docker compose --profile orchestration exec -T airflow-scheduler python -c '
import json, sys
print(next((str(d.get("is_paused", d.get("paused"))).lower()
            for d in json.load(sys.stdin) if d["dag_id"] == "refresh_serving"), "true"))' | tr -d '\r' || echo true)
  if [[ "$paused" == "false" ]]; then
    $AF dags pause refresh_serving >/dev/null && dag_was_active=1 && echo "paused DAG refresh_serving"
  fi
fi

restore() {
  if [[ ${#stopped[@]} -gt 0 ]]; then
    echo "restarting: ${stopped[*]}"
    docker compose --profile live up -d "${stopped[@]}"
  fi
  if [[ -n "$dag_was_active" ]]; then $AF dags unpause refresh_serving >/dev/null && echo "unpaused DAG refresh_serving"; fi
}
trap restore EXIT

if [[ ${#stopped[@]} -gt 0 ]]; then
  echo "stopping the live writers during the purge: ${stopped[*]}"
  docker compose --profile live stop "${stopped[@]}"
fi
"${JOB[@]}" --yes
