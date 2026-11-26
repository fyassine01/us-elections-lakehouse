-- Great Expectations results (chunk 6).
-- Idempotent: runs automatically on a fresh volume (after 20-roles.sh), and
-- "bash scripts/lake.sh db-migrate" re-applies it to an existing database.
\set ON_ERROR_STOP on
SET client_min_messages = warning;   -- no "already exists, skipping" NOTICE on re-apply
SET search_path TO dw;

CREATE TABLE IF NOT EXISTS gx_validations (
  run_id               TEXT        NOT NULL,              -- one gx_validate.py execution
  run_ts               TIMESTAMPTZ NOT NULL DEFAULT now(),
  suite                TEXT        NOT NULL,
  dataset              TEXT        NOT NULL,
  live_run_id          TEXT,                              -- simulation run validated (live suites)
  rows_validated       BIGINT      NOT NULL CHECK (rows_validated >= 0),
  evaluated            INTEGER     NOT NULL CHECK (evaluated >= 0),
  successful           INTEGER     NOT NULL CHECK (successful >= 0 AND successful <= evaluated),
  success_percent      DOUBLE PRECISION CHECK (success_percent BETWEEN 0 AND 100),
  success              BOOLEAN     NOT NULL,              -- GX verdict
  expected_success     BOOLEAN     NOT NULL DEFAULT TRUE, -- FALSE for the negative control
  outcome_ok           BOOLEAN     NOT NULL,              -- verdict as expected (+ fault coverage)
  failed_expectations  JSONB,
  data_docs_path       TEXT,
  PRIMARY KEY (run_id, suite)
);

CREATE INDEX IF NOT EXISTS gx_validations_suite_ts ON gx_validations (suite, run_ts DESC);

-- Latest result per suite, for the dashboard (chunk 10) and test T09.
CREATE OR REPLACE VIEW v_gx_latest AS
SELECT DISTINCT ON (suite)
       suite, dataset, run_id, run_ts, live_run_id, rows_validated, evaluated, successful,
       success_percent, success, expected_success, outcome_ok, failed_expectations, data_docs_path
FROM gx_validations
ORDER BY suite, run_ts DESC;

-- No GRANT needed: 20-roles.sh set ALTER DEFAULT PRIVILEGES FOR ROLE <lakehouse user>
-- IN SCHEMA dw, so dashboard_ro can SELECT every table and view created here.
