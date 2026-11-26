#!/usr/bin/env bash
# Chunk 6 acceptance test T09: Great Expectations validation reports are produced.
# Needs chunk 5 done: Silver tables + at least one simulation run in Silver
# (bash scripts/lake.sh check5 creates one).
#   bash scripts/check_chunk6.sh          (or: make check6)
# Author: Yassine FARAH
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
set -a; source .env; set +a

fails=0
pass() { printf '\033[32m[PASS]\033[0m %s\n' "$1"; }
fail() { printf '\033[31m[FAIL]\033[0m %s\n' "$1"; fails=$((fails + 1)); }
PY=python3; python3 -c "import sys" >/dev/null 2>&1 || PY=python
psql_dw() { docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "$1"; }

docker compose up -d --wait postgres minio >/dev/null 2>&1

# T09a - warehouse objects (idempotent migration, applied twice on purpose)
if bash scripts/lake.sh db-migrate >/dev/null && bash scripts/lake.sh db-migrate >/dev/null \
   && [[ "$(psql_dw "SELECT to_regclass('dw.gx_validations') IS NOT NULL AND to_regclass('dw.v_gx_latest') IS NOT NULL")" == "t" ]]; then
  pass "T09a dw.gx_validations + dw.v_gx_latest exist (migration idempotent)"
else
  fail "T09a db-migrate / warehouse objects"
fi

# T09b - the contract itself, on hand-made data (no MinIO): valid passes, every fault caught
if docker compose run --rm --no-deps -T spark python -m unittest tests.test_gx_suites >/dev/null 2>&1; then
  pass "T09b GX contract unit tests (valid event passes, 9 faults each caught by their expectation)"
else
  fail "T09b GX contract unit tests (run: docker compose run --rm --no-deps spark python -m unittest tests.test_gx_suites -v)"
fi

# T09c - the real run on Silver, used as a quality gate
echo "---- gx_validate.py --fail-on-error (about 3 minutes) ----"
docker compose run --rm -T spark python jobs/gx_validate.py --fail-on-error 2>&1 \
  | grep -v '^ Container' | grep -E '^\[gx\]|^       |^         '
gx_status=${PIPESTATUS[0]}   # exit code of gx_validate.py, not of grep
echo "----------------------------------------------------------"
[[ $gx_status -eq 0 ]] && pass "T09c every suite has its expected outcome (negative control fails as it must)" \
                       || fail "T09c unexpected suite outcome (exit $gx_status, see the [gx] lines above)"

# T09d - machine-readable summary of THIS run
summary=$(ls -t reports/gx/summary/gx-*.json 2>/dev/null | head -n1)
run_id=""
if [[ -n "$summary" ]] && verdict=$($PY - "$summary" <<'EOF'
import json, sys
s = json.load(open(sys.argv[1], encoding="utf-8"))
suites = {r["suite"]: r for r in s["suites"]}
neg = suites.get("quarantine_negative_control", {}).get("coverage", {})
ok = (s["all_outcomes_ok"] and len(suites) == 5 and neg.get("all_rows_caught")
      and all(r["evaluated"] > 0 for r in suites.values()))
print(s["run_id"], neg.get("rows_caught"), neg.get("rows"), sorted(neg.get("caught_by_fault", {})))
sys.exit(0 if ok else 1)
EOF
); then
  run_id=${verdict%% *}
  pass "T09d JSON summary $summary: 5 suites ok, negative control caught $(echo "$verdict" | cut -d' ' -f2-3 | tr ' ' '/') rows"
else
  fail "T09d JSON summary missing or not all outcomes ok ($summary)"
fi

# T09e - HTML Data Docs: index + one validation page per suite
index="reports/gx/gx/uncommitted/data_docs/local_site/index.html"
missing=""
for s in silver_history_county silver_census_county silver_live_current silver_live_events_sample quarantine_negative_control; do
  ls reports/gx/gx/uncommitted/data_docs/local_site/validations/"$s"/*/*/*.html >/dev/null 2>&1 || missing="$missing $s"
done
[[ -f "$index" && -z "$missing" ]] && pass "T09e HTML Data Docs: $index (+ a validation page per suite)" \
                                   || fail "T09e Data Docs missing (index or pages for:$missing)"

# T09f - results of THIS run in PostgreSQL, all 5 outcomes as expected
ok_rows=$(psql_dw "SELECT count(*) FILTER (WHERE outcome_ok) || '/' || count(*) FROM dw.gx_validations WHERE run_id = '${run_id:-none}'")
[[ "$ok_rows" == "5/5" ]] && pass "T09f dw.gx_validations: run $run_id -> $ok_rows suites with expected outcome" \
                          || fail "T09f dw.gx_validations for run ${run_id:-?}: $ok_rows"

# T09g - dashboard role reads the results, cannot write them (least privilege)
ro() { docker compose exec -T -e PGPASSWORD="$DASHBOARD_DB_PASSWORD" postgres \
         psql -h 127.0.0.1 -U "$DASHBOARD_DB_USER" -d "$POSTGRES_DB" -tAc "$1" 2>&1; }
read_ok=$(ro "SELECT count(*) FROM dw.v_gx_latest WHERE outcome_ok")
write_err=$(ro "DELETE FROM dw.gx_validations")
if [[ "$read_ok" =~ ^[0-9]+$ && "$read_ok" -ge 5 && "$write_err" == *"permission denied"* ]]; then
  pass "T09g $DASHBOARD_DB_USER reads dw.v_gx_latest ($read_ok suites ok) and cannot DELETE"
else
  fail "T09g dashboard role: read='$read_ok' write='${write_err:0:80}'"
fi

# T09h - generated reports stay out of Git (rebuilt from code)
git check-ignore -q reports/gx/summary/x.json && pass "T09h reports/gx/ is git-ignored" \
                                              || fail "T09h reports/gx/ is NOT git-ignored"

echo
if [[ $fails -eq 0 ]]; then echo "Chunk 6: ALL TESTS PASSED"; else echo "Chunk 6: $fails test(s) FAILED"; exit 1; fi
