#!/usr/bin/env bash
# Least-privilege, read-only role for the dashboard (GDPR / security:
# the presentation layer can read the warehouse but never modify it).
# format(%I, %L) + \gexec quote the name and password safely (no SQL
# injection from .env values).
set -euo pipefail

: "${DASHBOARD_DB_USER:?DASHBOARD_DB_USER must be set in .env}"
: "${DASHBOARD_DB_PASSWORD:?DASHBOARD_DB_PASSWORD must be set in .env}"

psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
     -v ro_user="$DASHBOARD_DB_USER" -v ro_pass="$DASHBOARD_DB_PASSWORD" <<'SQL'
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'ro_user', :'ro_pass')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'ro_user')
\gexec
SELECT format('GRANT CONNECT ON DATABASE %I TO %I', current_database(), :'ro_user') \gexec
SELECT format('GRANT USAGE ON SCHEMA dw TO %I', :'ro_user') \gexec
SELECT format('GRANT SELECT ON ALL TABLES IN SCHEMA dw TO %I', :'ro_user') \gexec
-- Tables that Spark (user POSTGRES_USER) creates later are readable too.
SELECT format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA dw GRANT SELECT ON TABLES TO %I',
              current_user, :'ro_user') \gexec
SQL
echo "read-only role ${DASHBOARD_DB_USER} ready"
