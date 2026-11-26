#!/usr/bin/env bash
# Creates .env from .env.example and replaces every "change_me_*" placeholder
# with a random 24-character secret. Refuses to overwrite an existing .env.
# Works in Linux, WSL, macOS (with GNU sed) and Git Bash on Windows.
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ -f .env ]]; then
  echo ".env already exists - delete it first if you really want a new one."
  exit 1
fi

cp .env.example .env
while grep -q 'change_me_[a-z0-9_]*' .env; do
  placeholder=$(grep -o -m1 'change_me_[a-z0-9_]*' .env)
  # No "tr </dev/urandom | head" here: with pipefail that dies with SIGPIPE (exit 141).
  random=$(head -c 512 /dev/urandom | LC_ALL=C tr -dc 'A-Za-z0-9')
  secret=${random:0:24}
  sed -i "s/${placeholder}/${secret}/" .env
done
# Airflow needs a real Fernet key (32 bytes, url-safe base64), not a plain secret.
if grep -q '^AIRFLOW_FERNET_KEY=$' .env; then
  fernet=$(head -c 32 /dev/urandom | base64 | tr '+/' '-_' | tr -d '\n')
  sed -i "s|^AIRFLOW_FERNET_KEY=$|AIRFLOW_FERNET_KEY=${fernet}|" .env
fi
chmod 600 .env 2>/dev/null || true   # no-op on NTFS, effective on Linux/WSL
echo ".env created with random local secrets."
