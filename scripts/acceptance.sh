#!/usr/bin/env bash
# Final acceptance campaign T01-T18 (chunk 12, guide section 18).
#
#   bash scripts/acceptance.sh [run_id]        # make acceptance [run=swing2020]
#
# Re-checks an ALREADY BUILT platform (after scripts/run_all.sh or chunks 1-11):
# it starts no simulation and no DAG, so it takes 5-10 minutes. Every test writes
# its full output to reports/acceptance/<UTC time>/Txx.log, and the campaign ends
# with reports/acceptance/<UTC time>/acceptance.md: the evidence table for the report.
# A test whose platform part is not running is FAILED, not skipped: start it first.
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
set -a; source .env; set +a

PY="python3"; python3 -c "import sys" >/dev/null 2>&1 || PY="python"
HOST_DOCS="$(pwd -W 2>/dev/null || pwd)/docs"

TS=$(date -u +%Y%m%dT%H%M%SZ)
OUT="reports/acceptance/$TS"
mkdir -p "$OUT"
declare -a ROWS=()
fails=0

psql_dw() { docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "$1" 2>/dev/null | tr -d '\r'; }
health() { docker inspect -f '{{.State.Health.Status}}' "$(docker compose ps -q "$1" 2>/dev/null | tr -d '\r')" 2>/dev/null | tr -d '\r'; }
spark_job() { docker compose run --rm -T spark python "$@"; }

# t <id> <title> <command...>: run, log, record
t() {
  local id="$1" title="$2"; shift 2
  local start=$SECONDS
  printf '%-4s %-58s ' "$id" "$title"
  if "$@" >"$OUT/$id.log" 2>&1; then
    printf '\033[32mPASS\033[0m (%ss)\n' $((SECONDS - start)); ROWS+=("| $id | $title | PASS | $((SECONDS - start)) s | [$id.log]($id.log) |")
  else
    printf '\033[31mFAIL\033[0m (%ss, see %s)\n' $((SECONDS - start)) "$OUT/$id.log"; fails=$((fails + 1))
    ROWS+=("| $id | $title | **FAIL** | $((SECONDS - start)) s | [$id.log]($id.log) |")
  fi
}

# ------------------------------------------------------------------ the tests
t01() { docker compose --profile '*' config --quiet && echo "compose file valid for every profile"; }
t02() { local h; h=$(health postgres); echo "postgres: $h"; [[ "$h" == healthy ]] && psql_dw "SELECT version()"; }
t03() { local h; h=$(health kafka); echo "kafka: $h"; [[ "$h" == healthy ]] && \
        docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe \
          --topic "$KAFKA_TOPIC"; }
t04() {
  local ls; ls=$(docker compose run --rm --no-deps -T --entrypoint sh minio-init -c \
    'mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc ls local' | tr -d '\r')
  echo "$ls"
  for b in bronze silver gold mlflow; do grep -q " ${b}/" <<<"$ls" || { echo "missing bucket $b"; return 1; }; done
}
t05() { [[ -n "$(docker compose --profile ingestion ps -q nifi | tr -d '\r')" ]] || { echo "NiFi is not running: make up-nifi"; return 1; }
        bash scripts/send_test_events.sh; }
t06() { spark_job jobs/inspect_bronze_live.py ${RUN:+--run-id "$RUN"}; }
t07() {
  local out
  out=$(docker compose run --rm --no-deps -T --entrypoint sh minio-init -c \
    'mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null &&
     mc ls --recursive local/bronze/landing/medsl/ && mc ls --recursive local/bronze/medsl_history/_delta_log/' | tr -d '\r')
  echo "$out"
  grep -qE 'countypres_.*\.csv' <<<"$out"
}
t08() { [[ -n "$RUN" ]] || { echo "no published run: give one (make acceptance run=...)"; return 1; }
        spark_job jobs/inspect_silver.py --run-id "$RUN"; }
t09() {
  local summary; summary=$(ls -t reports/gx/summary/*.json 2>/dev/null | head -n1)
  [[ -n "$summary" ]] || { echo "no GX JSON summary: make gx"; return 1; }
  echo "latest JSON summary: $summary"; cat "$summary"
  psql_dw "SELECT suite, outcome_ok, success_percent, run_ts FROM dw.v_gx_latest ORDER BY suite"
  [[ "$(psql_dw "SELECT count(*) FILTER (WHERE NOT outcome_ok) FROM dw.v_gx_latest")" == "0" ]]
}
t10() { spark_job jobs/inspect_gold.py --skip-live; }
t11() { [[ -n "$RUN" ]] || return 1; spark_job jobs/inspect_gold.py --run-id "$RUN" --strict; }
t12() { spark_job jobs/inspect_ml.py ${RUN:+--run-id "$RUN"}; }
t13() { curl -fsS "http://localhost:5000/api/2.0/mlflow/registered-models/get?name=state_flip_classifier" \
        && echo && curl -fsS "http://localhost:5000/health"; }
t14() {
  [[ -n "$(docker compose --profile orchestration ps -q airflow-scheduler | tr -d '\r')" ]] || { echo "Airflow is not running"; return 1; }
  local runs; runs=$(docker compose --profile orchestration exec -T airflow-scheduler \
    airflow dags list-runs -d batch_pipeline -o json 2>/dev/null | tr -d '\r')
  echo "$runs"
  grep -q '"state": "success"' <<<"$runs"
}
t15() { docker compose run --rm -T dw-inspector --require-live; }   # read-only role only
t16() { [[ -n "$(docker compose ps -q dashboard | tr -d '\r')" ]] || { echo "dashboard not running: make up-dashboard"; return 1; }
        docker compose exec -T dashboard python -m tests.smoke --require-data; }
t17() { [[ -n "$(docker compose --profile monitoring ps -q lakehouse-exporter | tr -d '\r')" ]] || { echo "make up-monitoring"; return 1; }
        docker compose --profile monitoring exec -T -e GRAFANA_ADMIN_USER -e GRAFANA_ADMIN_PASSWORD \
          lakehouse-exporter python tests/check_monitoring.py; }
t18() {
  docker compose run --rm -T -v "$HOST_DOCS:/docs" -e HOST_UID="$(id -u)" -e HOST_GID="$(id -g)" \
    spark python jobs/build_catalog.py --check --strict || return 1
  "$PY" scripts/check_governance.py
}

# ------------------------------------------------------------------ campaign
RUN_ARG=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --run-id) RUN_ARG="${2:?}"; shift 2 ;;
    *) RUN_ARG="$1"; shift ;;
  esac
done
RUN="${RUN_ARG:-$(psql_dw "SELECT run_id FROM dw.v_current_run" | tr -d '[:space:]')}"
echo "Acceptance campaign $TS  (simulation run: ${RUN:-none published})"
echo "Logs: $OUT/"
echo

t T01 "docker compose config valid"                    t01
t T02 "PostgreSQL healthy"                             t02
t T03 "Kafka healthy"                                  t03
t T04 "MinIO buckets bronze/silver/gold/mlflow"        t04
t T05 "NiFi -> Kafka (valid, invalid, malformed)"      t05
t T06 "Kafka -> Bronze Delta (stream)"                 t06
t T07 "MEDSL file in Bronze (landing + Delta)"         t07
t T08 "Silver quality (valid, quarantine, dedup)"      t08
t T09 "Great Expectations JSON report"                 t09
t T10 "Gold tables + Spark SQL"                        t10
t T11 "Lambda reconciliation batch vs live"            t11
t T12 "Spark MLlib model"                              t12
t T13 "MLflow run + registered model"                  t13
t T14 "Airflow batch DAG succeeded"                    t14
t T15 "PostgreSQL warehouse fed"                       t15
t T16 "Streamlit indicators"                           t16
t T17 "Grafana + Prometheus"                           t17
t T18 "Governance: catalogue, lineage, security"       t18

{
  echo "# Acceptance campaign $TS"
  echo
  echo "- Simulation run checked: \`${RUN:-none}\`"
  echo "- Host: $(uname -sr), Docker $(docker version --format '{{.Server.Version}}' 2>/dev/null | tr -d '\r')"
  echo "- Result: $((18 - fails)) / 18 passed"
  echo
  echo "| Test | What | Result | Time | Evidence |"
  echo "|---|---|---|---:|---|"
  printf '%s\n' "${ROWS[@]}"
} >"$OUT/acceptance.md"

echo
echo "Report: $OUT/acceptance.md"
if [[ $fails -eq 0 ]]; then echo "ACCEPTANCE: 18/18 PASSED"; else echo "ACCEPTANCE: $fails FAILED"; exit 1; fi
