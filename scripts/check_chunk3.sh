#!/usr/bin/env bash
# Chunk 3 acceptance tests:
#   T03n NiFi healthy
#   T05  NiFi -> Kafka (delegated to send_test_events.sh)
#   T07  batch files landed in MinIO bronze/landing/{medsl,census}/ with metadata
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
set -a; source .env; set +a

fails=0
pass() { printf '\033[32m[PASS]\033[0m %s\n' "$1"; }
fail() { printf '\033[31m[FAIL]\033[0m %s\n' "$1"; fails=$((fails + 1)); }

state=$(docker inspect -f '{{.State.Health.Status}}' "$(docker compose ps -q nifi)" 2>/dev/null)
[[ "$state" == "healthy" ]] && pass "T03n NiFi healthy" || fail "T03n NiFi healthy (state: ${state:-not running})"

t05_log=$(mktemp)
trap 'rm -f "$t05_log"' EXIT
bash scripts/send_test_events.sh >"$t05_log" 2>&1 \
  && pass "T05 NiFi -> Kafka + DLQ" || { fail "T05 NiFi -> Kafka"; cat "$t05_log"; }

mc_out=$(docker compose run --rm --no-deps --entrypoint sh minio-init -c '
  mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
  echo "--- medsl";  mc ls --recursive local/bronze/landing/medsl/
  echo "--- census"; mc ls --recursive local/bronze/landing/census/
  echo "--- metadata"; mc stat --recursive local/bronze/landing/medsl/
' 2>/dev/null)
echo "$mc_out"

grep -qE "countypres_.*\.csv" <<<"$mc_out" && pass "T07 MEDSL file in bronze/landing/medsl/" || fail "T07 MEDSL file in bronze/landing/medsl/"
grep -qE "acs5_[0-9]{4}_county\.json" <<<"$mc_out" && pass "T07b Census JSON in bronze/landing/census/" || fail "T07b Census JSON in bronze/landing/census/"
grep -qi "sha256" <<<"$mc_out" && pass "T07c provenance metadata (sha256) on landed objects" || fail "T07c provenance metadata on landed objects"

echo
if [[ $fails -eq 0 ]]; then echo "Chunk 3: ALL TESTS PASSED"; else echo "Chunk 3: $fails test(s) FAILED"; exit 1; fi
