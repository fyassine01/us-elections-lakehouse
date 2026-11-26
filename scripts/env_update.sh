#!/usr/bin/env bash
# Adds to an EXISTING .env every key that .env.example gained in later chunks.
# Never changes a value you already have. New "change_me_*" placeholders get a
# random 24-character secret; an empty AIRFLOW_FERNET_KEY gets a valid Fernet key.
#   make env-update
set -euo pipefail
cd "$(dirname "$0")/.."

[[ -f .env ]] || { echo "No .env yet: run 'make env' first."; exit 1; }

random_secret() {
  local random
  random=$(head -c 512 /dev/urandom | LC_ALL=C tr -dc 'A-Za-z0-9')
  printf '%s' "${random:0:24}"
}
fernet_key() {   # 32 random bytes, url-safe base64 (44 characters)
  head -c 32 /dev/urandom | base64 | tr '+/' '-_' | tr -d '\n'
}

added=0
while IFS= read -r line; do
  line="${line%$'\r'}"
  [[ "$line" =~ ^([A-Z][A-Z0-9_]*)=(.*)$ ]] || continue
  key="${BASH_REMATCH[1]}"
  value="${BASH_REMATCH[2]}"
  grep -q "^${key}=" .env && continue
  if [[ "$value" == change_me_* ]]; then
    value=$(random_secret)
  elif [[ "$key" == "AIRFLOW_FERNET_KEY" ]]; then
    value=$(fernet_key)
  fi
  printf '%s=%s\n' "$key" "$value" >> .env
  echo "added ${key}"
  added=$((added + 1))
done < .env.example

# A Fernet key present but empty (e.g. copied by an older make env) is filled too.
if grep -q '^AIRFLOW_FERNET_KEY=$' .env; then
  sed -i "s|^AIRFLOW_FERNET_KEY=$|AIRFLOW_FERNET_KEY=$(fernet_key)|" .env
  echo "filled AIRFLOW_FERNET_KEY"
fi
chmod 600 .env 2>/dev/null || true
echo ".env up to date (${added} key(s) added)."
