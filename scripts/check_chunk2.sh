#!/usr/bin/env bash
# Chunk 2 acceptance tests: data checks run in the Spark image
# (scripts/check_chunk2.py), Git hygiene checks run here on the host.
# Exit code: 1 = a test failed, 2 = some inputs still missing, 0 = all passed.
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1          # Git Bash: keep /scripts/... arguments as-is
[[ -f .env ]] || { echo "No .env - run: bash scripts/lake.sh env"; exit 1; }

docker compose run --rm --no-deps -T spark python /scripts/check_chunk2.py 2>&1 | grep -v -E '^ ?Container '
rc=${PIPESTATUS[0]}

# Git hygiene (only meaningful inside a Git repository).
if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  if git check-ignore -q .env && git check-ignore -q data/raw/medsl/x.csv \
     && git check-ignore -q data/synthetic/medsl/x.csv && ! git check-ignore -q data/raw/_manifest.json; then
    printf '\033[32m[PASS]\033[0m C2-10 Git: .env and data ignored, _manifest.json versioned\n'
  else
    printf '\033[31m[FAIL]\033[0m C2-10 Git ignore rules\n'; rc=1
  fi
fi
exit "$rc"
