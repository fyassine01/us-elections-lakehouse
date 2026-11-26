#!/usr/bin/env bash
# Chunk 11 acceptance test T17 (Grafana: Prometheus data source configured, panels displayed).
# Needs the core and the stream running (make up-core, make up-stream, silver-live), and
# chunk 9/10 for the warehouse metrics. Airflow is optional (its metrics are checked if it runs).
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
DC="docker compose --profile monitoring"

wait_healthy() {   # wait_healthy <service> <tries>
  local status="starting"
  for _ in $(seq 1 "$2"); do
    status=$(docker inspect -f '{{.State.Health.Status}}' "$($DC ps -q "$1")" 2>/dev/null || echo starting)
    [[ "$status" == "healthy" ]] && return 0
    sleep 5
  done
  echo "$1 is not healthy ($status): $DC logs $1"; return 1
}

echo "1) .env (Grafana admin password) and compose file"
bash scripts/env_update.sh
grep -qE '^GRAFANA_ADMIN_PASSWORD=.+' .env || { echo "   GRAFANA_ADMIN_PASSWORD is empty in .env"; exit 1; }
$DC config --quiet

echo "2) promtool: configuration, rules, rule unit tests"
$DC run --rm -T --no-deps --entrypoint promtool prometheus check config /etc/prometheus/prometheus.yml
$DC run --rm -T --no-deps --entrypoint promtool prometheus test rules /etc/prometheus/tests/lakehouse_rules_test.yml

echo "3) Exporter unit tests"
$DC build lakehouse-exporter
$DC run --rm -T --no-deps lakehouse-exporter python -m unittest discover -s tests -v

echo "4) Restart the streaming drivers so they expose /metrics/prometheus (session.py changed)"
docker compose up -d stream-bronze silver-live
docker compose restart stream-bronze silver-live
if [[ -n "$(docker compose --profile orchestration ps -q airflow-scheduler 2>/dev/null)" ]]; then
  echo "   Airflow is running: rebuild + recreate it with StatsD enabled"
  docker compose --profile orchestration up -d --build statsd-exporter spark-runner airflow-init airflow-webserver airflow-scheduler
  AIRFLOW_FLAG="--require-airflow"
else
  AIRFLOW_FLAG=""
fi

echo "5) Start monitoring"
$DC up -d --build prometheus grafana lakehouse-exporter kafka-exporter statsd-exporter
wait_healthy prometheus 30
wait_healthy grafana 40
wait_healthy lakehouse-exporter 30
echo "   waiting 60 s for a few scrapes..."
sleep 60

echo "6) T17 checks (targets, metrics, rules, Grafana data source and dashboard)"
set -a; source .env; set +a
$DC exec -T -e GRAFANA_ADMIN_USER="${GRAFANA_ADMIN_USER:-admin}" -e GRAFANA_ADMIN_PASSWORD="$GRAFANA_ADMIN_PASSWORD" \
  lakehouse-exporter python tests/check_monitoring.py $AIRFLOW_FLAG

echo
echo "Chunk 11: ALL TESTS PASSED"
echo "Grafana http://localhost:${GRAFANA_HOST_PORT:-3001} (home = US Elections Lakehouse overview), Prometheus http://localhost:9090/alerts"
echo "Optional: NiFi metrics (guide section 8 of chunk 11) and make up-monitoring-system (cAdvisor)."
