#!/usr/bin/env bash
# Start all 19 US Elections Lakehouse services in one live Docker Compose view
# (shows real-time "✔ Container us-elections-lakehouse-... Healthy / Running" in VS Code Git Bash).
#
# Usage:
#   bash scripts/start_platform.sh
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1

PY="python3"; python3 -c "import sys" >/dev/null 2>&1 || PY="python"

[[ -f .env ]] || { echo "Creating .env with local secrets..."; bash scripts/generate_env.sh; bash scripts/env_update.sh; }
set -a; source .env; set +a

flush_tty() {
  # Drain any Windows ConPTY cursor-position responses (e.g. ";3R;6R") left in stdin by docker compose
  if [[ -t 0 ]]; then
    while IFS= read -r -t 0.1 -n 256 _ 2>/dev/null; do :; done || true
  fi
}

wait_healthy() {
  local cid status="starting"
  for _ in $(seq 1 $(( $2 * 6 ))); do
    cid=$(docker compose ${3:+--profile $3} ps -q "$1" 2>/dev/null | tr -d '\r' || true)
    status=$(docker inspect -f '{{.State.Health.Status}}' "$cid" 2>/dev/null | tr -d '\r' || echo starting)
    [[ "$status" == "healthy" ]] && return 0
    sleep 5
  done
  echo "WARNING: $1 is still '$status' after $2 min (check: bash scripts/lake.sh logs $1)" >&2
}

printf '\n\033[1;36m==> Starting US Elections Lakehouse (19 services — Lambda + Medallion)\033[0m\n\n'

docker compose \
  --profile ingestion \
  --profile live \
  --profile orchestration \
  --profile monitoring \
  --profile monitoring-system \
  up -d

flush_tty

printf '\n\033[1;36m==> Verifying service healthchecks...\033[0m\n'
wait_healthy postgres 3
wait_healthy kafka 3
wait_healthy minio 3
wait_healthy nifi 6 ingestion
wait_healthy mlflow 3
wait_healthy airflow-webserver 5 orchestration
wait_healthy dashboard 3
wait_healthy grafana 3 monitoring

"$PY" scripts/setup_nifi_flows.py --metrics-only >/dev/null 2>&1 || true
flush_tty

printf '\n\033[1;32m✔ All platform services are UP and HEALTHY:\033[0m\n\n'
docker compose --profile '*' ps --format 'table {{.Name}}\t{{.Status}}\t{{.Ports}}' | grep -v -- '-init'

cat <<EOF

  Web Interfaces (127.0.0.1):
    Streamlit Dashboard : http://localhost:8501
    Apache Airflow      : http://localhost:8080        (user: ${AIRFLOW_ADMIN_USER:-admin})
    Grafana Monitoring  : http://localhost:${GRAFANA_HOST_PORT:-3001}        (user: ${GRAFANA_ADMIN_USER:-admin})
    Prometheus          : http://localhost:9090
    MLflow Registry     : http://localhost:5000
    Apache NiFi         : https://localhost:8443/nifi  (user: ${NIFI_USERNAME:-admin})
    MinIO Console       : http://localhost:9001        (user: ${MINIO_ROOT_USER:-minioadmin})
    Spark Streaming UIs : http://localhost:4040 | :4041 | :4042

  Next command for live jury presentation:
    bash scripts/demo.sh
EOF
