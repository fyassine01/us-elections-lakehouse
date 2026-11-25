#!/usr/bin/env bash
# Runs ONCE, on the very first start of an empty PostgreSQL volume.
# CREATE DATABASE cannot run inside a transaction block, so it lives in its
# own shell script instead of being mixed with CREATE TABLE statements.
set -euo pipefail

create_db() {
  local db="$1"
  if psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc \
       "SELECT 1 FROM pg_database WHERE datname = '${db}'" | grep -q 1; then
    echo "database ${db} already exists"
  else
    psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
         -c "CREATE DATABASE ${db} OWNER \"${POSTGRES_USER}\";"
    echo "database ${db} created"
  fi
}

create_db airflow   # Airflow metadata (chunk 9)
create_db mlflow    # MLflow tracking backend (chunk 8)
