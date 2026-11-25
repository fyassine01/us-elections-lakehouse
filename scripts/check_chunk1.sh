#!/usr/bin/env bash
# Chunk 1 acceptance tests. Every line prints PASS or FAIL; exit code 1 on failure.
#   T01  compose syntax            T02  PostgreSQL healthy
#   T03  Kafka healthy             T03b MinIO healthy
#   T04  MinIO buckets             T04b Kafka topics
#   T04c databases                 T04d dim_state seeded
#   T04e dashboard role read-only  T04f MinIO app user least privilege
#   T04g Spark gets no root secret T00b unit tests
#   T00  Spark + Delta + S3A + Kafka + JDBC smoke test
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1          # Git Bash: keep /opt/... arguments as-is
[[ -f .env ]] || { echo "No .env - run: bash scripts/lake.sh env"; exit 1; }
set -a; source .env; set +a

fails=0
pass() { printf '\033[32m[PASS]\033[0m %s\n' "$1"; }
fail() { printf '\033[31m[FAIL]\033[0m %s\n' "$1"; fails=$((fails + 1)); }
health() { docker inspect -f '{{.State.Health.Status}}' "$(docker compose ps -q "$1")" 2>/dev/null; }
mc_run() { docker compose run --rm --no-deps -T --entrypoint sh minio-init -c "$1" 2>&1; }

# ---------------------------------------------------------------- T01-T03
docker compose config --quiet && pass "T01 docker compose config" || fail "T01 docker compose config"

[[ "$(health postgres)" == "healthy" ]] && pass "T02 PostgreSQL healthy" || fail "T02 PostgreSQL healthy"
[[ "$(health kafka)" == "healthy" ]]    && pass "T03 Kafka healthy"      || fail "T03 Kafka healthy"
[[ "$(health minio)" == "healthy" ]]    && pass "T03b MinIO healthy"     || fail "T03b MinIO healthy"

# ---------------------------------------------------------------- T04 MinIO
buckets=$(mc_run 'mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc ls local')
missing=""
for b in bronze silver gold mlflow; do grep -q " ${b}/" <<<"$buckets" || missing+=" $b"; done
[[ -z "$missing" ]] && pass "T04 MinIO buckets bronze/silver/gold/mlflow" || fail "T04 MinIO buckets (missing:$missing)"

# App user: may write inside a project bucket, may NOT create buckets or use the admin API.
priv=$(mc_run '
  mc alias set app http://minio:9000 "$S3_ACCESS_KEY" "$S3_SECRET_KEY" >/dev/null || { echo "LOGIN_FAILED"; exit 0; }
  echo probe | mc pipe app/bronze/_probe.txt >/dev/null && mc rm app/bronze/_probe.txt >/dev/null && echo "WRITE_OK"
  mc mb app/not-allowed >/dev/null 2>&1 && echo "MB_ALLOWED"
  mc admin user list app >/dev/null 2>&1 && echo "ADMIN_ALLOWED"
  exit 0')
if grep -q WRITE_OK <<<"$priv" && ! grep -qE 'MB_ALLOWED|ADMIN_ALLOWED|LOGIN_FAILED' <<<"$priv"; then
  pass "T04f MinIO app user: writes bronze, cannot create buckets or administer"
else
  fail "T04f MinIO app user least privilege ($(tr '\n' ' ' <<<"$priv"))"
fi

# ---------------------------------------------------------------- T04 Kafka
topics=$(docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list 2>/dev/null | tr -d '\r')
grep -qx "$KAFKA_TOPIC" <<<"$topics" && grep -qx "$KAFKA_DLQ_TOPIC" <<<"$topics" \
  && pass "T04b Kafka topics $KAFKA_TOPIC + $KAFKA_DLQ_TOPIC" || fail "T04b Kafka topics ($topics)"

# ---------------------------------------------------------------- T04 PostgreSQL
pg() { docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "$1" 2>&1 | tr -d '\r'; }

dbs=$(pg "SELECT string_agg(datname, ',' ORDER BY datname) FROM pg_database WHERE datname IN ('airflow','mlflow','elections_dw')")
[[ "$dbs" == "airflow,elections_dw,mlflow" ]] && pass "T04c databases airflow/mlflow/elections_dw" || fail "T04c databases ($dbs)"

nstates=$(pg "SELECT count(*) || '/' || sum(electoral_votes) FROM dw.dim_state")
[[ "$nstates" == "51/538" ]] && pass "T04d dw.dim_state seeded (51 rows, 538 electoral votes)" || fail "T04d dw.dim_state ($nstates)"

ro() { docker compose exec -T -e PGPASSWORD="$DASHBOARD_DB_PASSWORD" postgres \
         psql -h localhost -U "$DASHBOARD_DB_USER" -d "$POSTGRES_DB" -tAc "$1" 2>&1 | tr -d '\r'; }
ro_read=$(ro "SELECT count(*) FROM dw.dim_state")
ro_write=$(ro "DELETE FROM dw.dim_state WHERE false")
if [[ "$ro_read" == "51" ]] && grep -q "permission denied" <<<"$ro_write"; then
  pass "T04e dashboard role can read but not modify"
else
  fail "T04e dashboard role (read=$ro_read, write=$ro_write)"
fi

# ---------------------------------------------------------------- Spark
if docker compose run --rm --no-deps -T spark sh -c \
     'test -n "$S3_ACCESS_KEY" && test -z "${MINIO_ROOT_PASSWORD:-}" && test -z "${DASHBOARD_DB_PASSWORD:-}"' ; then
  pass "T04g Spark container has the app key but no MinIO root / dashboard secret"
else
  fail "T04g Spark container environment leaks secrets"
fi

if docker compose run --rm --no-deps -T spark python -m pytest -q tests; then
  pass "T00b reference-data unit tests"
else
  fail "T00b reference-data unit tests"
fi

if docker compose run --rm -T spark python jobs/smoke_test.py; then
  pass "T00 Spark 3.5.1 + Delta 3.2.0 + S3A + Kafka + JDBC"
else
  fail "T00 Spark smoke test"
fi

echo
if [[ $fails -eq 0 ]]; then echo "Chunk 1: ALL TESTS PASSED"; else echo "Chunk 1: $fails test(s) FAILED"; exit 1; fi
