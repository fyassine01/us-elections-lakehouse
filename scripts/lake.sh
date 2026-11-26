#!/usr/bin/env bash
# Task runner for the US Elections Lakehouse.
# Works in Git Bash (Windows), WSL, Linux and macOS - no "make" required.
#   bash scripts/lake.sh help
# The Makefile only forwards to this script, so both stay in sync.
set -euo pipefail
cd "$(dirname "$0")/.."

# Git Bash rewrites arguments that look like Unix paths ("/opt/kafka/bin/...")
# into Windows paths ("C:/Program Files/Git/opt/..."), which breaks every
# "docker compose exec <svc> /some/path". Turn that conversion off.
export MSYS_NO_PATHCONV=1

dc() { docker compose "$@"; }

usage() {
  cat <<'EOF'
Usage: bash scripts/lake.sh <command>

  env              create .env with random local secrets (once)
  config           T01 - validate docker-compose.yml
  build            build the Spark 3.5.1 + Delta 3.2.0 image
  up               start PostgreSQL, MinIO, Kafka + bucket/topic bootstrap
  status           show containers and health
  smoke            Spark/Delta/MinIO/Kafka/JDBC smoke test
  unit             pure-Python unit tests (no services needed)
  check            every chunk-1 acceptance test

  data-medsl       chunk 2 - download MEDSL (pinned Dataverse version, MD5 check)
  data-census      chunk 2 - Census ACS 5-year 2012/2016/2020 (CENSUS_API_KEY in .env)
  data-synthetic   chunk 2 - synthetic fallback in data/synthetic/ (never mixed with real)
  profile          chunk 2 - profiling reports in reports/profiling/
  data             chunk 2 - data-medsl + data-census + profile
  check2           every chunk-2 acceptance test
  up-nifi          chunk 3 - start NiFi 1.27.0 (first start takes 1-3 minutes)
  nifi-setup       chunk 3 - provision & export the 3 NiFi flows via REST API
  nifi-test        chunk 3 - send test events through NiFi and read them from Kafka
  check3           every chunk-3 acceptance test (T03n + T05 + T07)
  up-stream        chunk 4 - start the Kafka -> Bronze streaming job (Spark UI :4040)
  simulate         chunk 4 - full 2020 replay, all counties, 15 minutes
  simulate-swing   chunk 4 - 7 swing states, 5 minutes (demo size)
  inspect-live     chunk 4 - counts and samples of the live Bronze tables
  check4           every chunk-4 acceptance test (T06 end-to-end)
  test-rules       chunk 5 - unit tests of the Silver rules (no MinIO needed)
  bronze-batch     chunk 5 - landing files -> Bronze Delta (MEDSL + Census)
  silver-batch     chunk 5 - Bronze -> Silver history + census (full recompute)
  up-silver-live   chunk 5 - start continuous Bronze -> Silver live job (:4041)
  silver-live-once chunk 5 - process live Bronze backlog once, then stop
  check5           every chunk-5 acceptance test (T08 end-to-end)
  db-migrate       apply the idempotent SQL files added after the first start (postgres/init/3x-*.sql)
  gx               chunk 6 - Great Expectations suites + HTML Data Docs (latest simulation run)
  check6           every chunk-6 acceptance test (T09)
  gold-batch       chunk 7 - Silver -> Gold history, features, cube (Spark SQL)
  gold-live        chunk 7 - Gold live view + Lambda reconciliation (--run-id <id>)
  up-gold-live     chunk 7 - start service that rebuilds Gold live every 30 s (:4042)
  gold-sql         chunk 7 - run Spark SQL analytics queries (--query <name>)
  inspect-gold     chunk 7 - checks T10 + T11 on the latest run (or --run-id <id>)
  check7           every chunk-7 acceptance test (T10 + T11 end-to-end)
  up-mlflow        chunk 8 - start the MLflow tracking server (UI http://localhost:5000)
  train            chunk 8 - Gold ml_features + MLlib training, tracked in MLflow
  predict-live     chunk 8 - score a simulation run -> gold/state_predictions (--run-id <id>)
  inspect-ml       chunk 8 - checks T12 + T13
  check8           every chunk-8 acceptance test (T12 + T13)
  env-update       chunk 9 - add new .env.example keys to existing .env
  up-airflow       chunk 9 - start spark-runner + Airflow (UI http://localhost:8080)
  airflow          chunk 9 - run Airflow CLI in airflow-scheduler
  dag-batch        chunk 9 - unpause + trigger batch_pipeline DAG (T14)
  dag-live         chunk 9 - unpause + trigger refresh_serving DAG
  publish-dw       chunk 9 - Gold -> PostgreSQL warehouse (--scope batch|live|all)
  maintain         chunk 9 - Delta OPTIMIZE + VACUUM 168 h (--dry-run)
  inspect-dw       chunk 9 - warehouse checks T15 as read-only role (--require-live)
  check9           every chunk-9 acceptance test (T14 + T15 end-to-end)
  up-dashboard     chunk 10 - build + start Streamlit dashboard (http://localhost:8501)
  up-live-serving  chunk 10 - start silver-live + gold-live + publish-live
  dashboard-test   chunk 10 - dashboard unit tests (no database needed)
  dashboard-smoke  chunk 10 - render every page against real warehouse (T16)
  check10          every chunk-10 acceptance test (T16 end-to-end)
  up-monitoring         chunk 11 - Prometheus (:9090) + Grafana (:3000) + exporters
  up-monitoring-system  chunk 11 - opt-in cAdvisor (container CPU/memory)
  prom-check            chunk 11 - promtool: config, rules and rule unit tests
  exporter-test         chunk 11 - unit tests of the lakehouse exporter
  metrics               chunk 11 - print current lakehouse_* metrics
  check11               every chunk-11 acceptance test (T17 end-to-end)
  psql             open psql on the warehouse
  logs [service]   follow logs (all services, or one)
  stop             stop containers, keep data
  down             remove containers, keep volumes (data)
  reset-dangerous  DELETE all containers AND volumes (all lake/DB data)
EOF
}

cmd="${1:-help}"
[[ $# -gt 0 ]] && shift

case "$cmd" in
  env)    bash scripts/generate_env.sh ;;
  config) dc config --quiet && echo "docker-compose.yml is valid" ;;
  build)  dc build spark ;;
  up)
    dc up -d --wait postgres minio kafka
    # One-shot bootstrap containers: run in the foreground, fail if they fail.
    dc up --no-log-prefix --abort-on-container-failure minio-init kafka-init
    dc ps
    ;;
  status) dc ps -a ;;
  smoke)  dc run --rm spark python jobs/smoke_test.py ;;
  unit)   dc run --rm --no-deps spark python -m pytest -q tests ;;
  check)  bash scripts/check_chunk1.sh ;;
  # Chunk 2: everything runs in the pinned Spark image (Python 3.11 + pandas),
  # --no-deps: no need to start MinIO, Kafka or PostgreSQL for this.
  data-medsl)     dc run --rm --no-deps spark python /scripts/download_medsl.py "$@" ;;
  data-census)    dc run --rm --no-deps spark python /scripts/fetch_census.py "$@" ;;
  data-synthetic) dc run --rm --no-deps spark python /scripts/generate_synthetic.py "$@" ;;
  profile)        dc run --rm --no-deps spark python /scripts/profile_sources.py "$@" ;;
  data)
    bash "$0" data-medsl
    bash "$0" data-census
    bash "$0" profile
    ;;
  check2) bash scripts/check_chunk2.sh ;;
  # Chunk 3: Apache NiFi 1.27.0 ingestion
  up-nifi)
    dc --profile ingestion up -d nifi
    echo "UI: https://localhost:8443/nifi  (user/password: NIFI_USERNAME / NIFI_PASSWORD in .env)"
    ;;
  nifi-setup)
    if python3 -c "import sys" >/dev/null 2>&1; then
      python3 scripts/setup_nifi_flows.py "$@"
    else
      python scripts/setup_nifi_flows.py "$@"
    fi
    ;;
  nifi-test) bash scripts/send_test_events.sh ;;
  check3)    bash scripts/check_chunk3.sh ;;
  # Chunk 4: election-night simulator & Kafka -> Bronze Structured Streaming
  up-stream)      dc up -d stream-bronze ;;
  simulate)       dc run --rm producer --duration-minutes 15 "$@" ;;
  simulate-swing) dc run --rm producer --states AZ GA MI NV NC PA WI --duration-minutes 5 --run-id swing2020 "$@" ;;
  inspect-live)   dc run --rm spark python jobs/inspect_bronze_live.py "$@" ;;
  check4)         bash scripts/check_chunk4.sh ;;
  # Chunk 5: Bronze batch + Silver quality, deduplication, quarantine & MERGE
  test-rules)       dc run --rm --no-deps spark python -m unittest discover -s tests -v ;;
  bronze-batch)
    dc run --rm spark python jobs/bronze_history.py
    dc run --rm spark python jobs/bronze_census.py
    ;;
  silver-batch)
    dc run --rm spark python jobs/silver_history.py
    dc run --rm spark python jobs/silver_census.py
    ;;
  up-silver-live)   dc up -d silver-live ;;
  silver-live-once) dc run --rm spark python jobs/silver_live.py --once ;;
  check5)           bash scripts/check_chunk5.sh ;;
  # Chunk 6: Great Expectations validation reports
  db-migrate)
    set -a; source .env; set +a
    for f in postgres/init/[3-9]*.sql; do
      echo "applying $f"
      dc exec -T postgres psql -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"         -f "/docker-entrypoint-initdb.d/$(basename "$f")"
    done
    ;;
  gx)     dc run --rm spark python jobs/gx_validate.py "$@" ;;
  check6) bash scripts/check_chunk6.sh ;;
  # Chunk 7: Gold layer, Spark SQL cube & Lambda reconciliation
  gold-batch)   dc run --rm spark python jobs/gold_batch.py "$@" ;;
  gold-live)    dc run --rm spark python jobs/gold_live.py "$@" ;;
  up-gold-live) dc --profile live up -d gold-live ;;
  gold-sql)     dc run --rm spark python jobs/gold_sql.py "$@" ;;
  inspect-gold) dc run --rm spark python jobs/inspect_gold.py "$@" ;;
  check7)       bash scripts/check_chunk7.sh ;;
  # Chunk 8: Spark MLlib + MLflow tracking & model registry
  up-mlflow)
    dc up -d --build mlflow
    echo "MLflow UI: http://localhost:5000"
    ;;
  train)        dc run --rm spark python jobs/train_flip_model.py "$@" ;;
  predict-live) dc run --rm spark python jobs/predict_live.py "$@" ;;
  inspect-ml)   dc run --rm spark python jobs/inspect_ml.py "$@" ;;
  check8)       bash scripts/check_chunk8.sh ;;
  # Chunk 9: Airflow orchestration & PostgreSQL serving warehouse
  env-update)   bash scripts/env_update.sh ;;
  up-airflow)
    dc --profile orchestration up -d --build spark-runner airflow-init airflow-webserver airflow-scheduler
    echo "Airflow UI: http://localhost:8080  (login: AIRFLOW_ADMIN_USER / AIRFLOW_ADMIN_PASSWORD in .env)"
    ;;
  airflow)      dc --profile orchestration exec airflow-scheduler airflow "$@" ;;
  dag-batch)
    dc --profile orchestration exec airflow-scheduler airflow dags unpause batch_pipeline
    dc --profile orchestration exec airflow-scheduler airflow dags trigger batch_pipeline
    ;;
  dag-live)
    dc --profile orchestration exec airflow-scheduler airflow dags unpause refresh_serving
    dc --profile orchestration exec airflow-scheduler airflow dags trigger refresh_serving
    ;;
  publish-dw)   dc run --rm spark python jobs/publish_dw.py "$@" ;;
  maintain)     dc run --rm spark python jobs/maintain_delta.py --retention-hours 168 "$@" ;;
  inspect-dw)   dc run --rm spark python jobs/inspect_dw.py "$@" ;;
  check9)       bash scripts/check_chunk9.sh ;;
  # Chunk 10: Streamlit decision dashboard & live publishing service
  up-dashboard)
    dc up -d --build dashboard
    echo "Dashboard: http://localhost:8501"
    ;;
  up-live-serving)
    dc up -d silver-live
    dc --profile live up -d gold-live publish-live
    ;;
  dashboard-test)  dc run --rm --no-deps dashboard python -m unittest discover -s tests -v ;;
  dashboard-smoke) dc exec -T dashboard python -m tests.smoke --require-data ;;
  check10)         bash scripts/check_chunk10.sh ;;
  # Chunk 11: Prometheus & Grafana monitoring
  up-monitoring)
    dc --profile monitoring up -d --build prometheus grafana lakehouse-exporter kafka-exporter statsd-exporter
    echo "Prometheus: http://localhost:9090   Grafana: http://localhost:${GRAFANA_HOST_PORT:-3001} (GRAFANA_ADMIN_USER / GRAFANA_ADMIN_PASSWORD in .env)"
    ;;
  up-monitoring-system) dc --profile monitoring-system up -d cadvisor ;;
  prom-check)
    dc --profile monitoring run --rm -T --no-deps --entrypoint promtool prometheus check config /etc/prometheus/prometheus.yml
    dc --profile monitoring run --rm -T --no-deps --entrypoint promtool prometheus test rules /etc/prometheus/tests/lakehouse_rules_test.yml
    ;;
  exporter-test)
    dc --profile monitoring build lakehouse-exporter
    dc --profile monitoring run --rm -T --no-deps lakehouse-exporter python -m unittest discover -s tests -v
    ;;
  metrics)
    dc --profile monitoring exec -T lakehouse-exporter python -c "import urllib.request; print(urllib.request.urlopen('http://localhost:9108/metrics').read().decode())" | grep '^lakehouse_'
    ;;
  check11) bash scripts/check_chunk11.sh ;;
  psql)
    set -a; source .env; set +a
    dc exec postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" ;;
  logs)   dc logs -f --tail=100 "$@" ;;
  stop)   dc stop ;;
  down)   dc down ;;
  reset-dangerous)
    read -r -p "This deletes ALL PostgreSQL, MinIO and Kafka data. Type 'yes': " answer
    [[ "$answer" == "yes" ]] || { echo "Aborted."; exit 1; }
    dc --profile '*' down -v
    ;;
  help|-h|--help) usage ;;
  *) echo "Unknown command: $cmd"; echo; usage; exit 1 ;;
esac
