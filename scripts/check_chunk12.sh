#!/usr/bin/env bash
# Chunk 12 acceptance test T18 (governance: catalogue, data dictionary, lineage and GDPR documented).
# Needs the platform built (chunks 1-11, or scripts/run_all.sh). Deletes nothing: the purge
# procedure is exercised in dry-run mode only.
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
set -a; source .env; set +a

LAKE="bash scripts/lake.sh"
PY="python3"; python3 -c "import sys" >/dev/null 2>&1 || PY="python"

fails=0
pass() { printf '\033[32m[PASS]\033[0m %s\n' "$1"; }
fail() { printf '\033[31m[FAIL]\033[0m %s\n' "$1"; fails=$((fails + 1)); }

echo "1) Catalogue unit tests (validation, cycles, every table written by the code is catalogued)"
$LAKE catalog-test && pass "T18a catalogue unit tests" || fail "T18a catalogue unit tests"

echo "2) Catalogue + lineage generated from the real tables (--check --strict)"
$LAKE catalog --strict && pass "T18b no undocumented or missing table, Bronze append-only" \
  || fail "T18b catalogue check (see reports/governance/catalog_check.json)"
grep -q '^| Column | Type | Nullable |' docs/data_catalog.md && pass "T18c docs/data_catalog.md has real schemas" \
  || fail "T18c docs/data_catalog.md"
grep -q '```mermaid' docs/lineage.md && grep -q 'Census API -> NiFi' docs/lineage.md \
  && pass "T18d docs/lineage.md (graph + text lineage)" || fail "T18d docs/lineage.md"

echo "3) Security and GDPR checks"
"$PY" scripts/check_governance.py && pass "T18e governance checks (secrets, ports, tags, docs)" \
  || fail "T18e governance checks"
for f in docs/gdpr_security.md docs/data_dictionary.md docs/deliverables.md; do
  [[ -s "$f" ]] && pass "T18f $f present" || fail "T18f $f missing"
done

echo "4) Test-data deletion procedure (dry run on the current run, nothing deleted)"
RUN=$(docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc \
  "SELECT run_id FROM dw.v_current_run" 2>/dev/null | tr -d '[:space:]')
if [[ -n "$RUN" ]]; then
  $LAKE purge-run --run-id "$RUN" --dry-run --include-bronze && pass "T18g purge dry run of '$RUN'" \
    || fail "T18g purge dry run"
else
  fail "T18g no published run to exercise the purge on (run a simulation first)"
fi

echo
if [[ $fails -eq 0 ]]; then echo "Chunk 12: T18 PASSED"; else echo "Chunk 12: $fails check(s) FAILED"; exit 1; fi
