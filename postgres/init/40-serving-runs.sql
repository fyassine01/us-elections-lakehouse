-- =====================================================================
--  Chunk 9: serving tables keyed by simulation run + staging schema.
--  Idempotent: safe to re-apply with   make db-migrate
--
--  The chunk-1 versions of fact_state_live, fact_swing_prediction and
--  fact_reconciliation had no run_id. Nothing published into them before
--  this chunk, so they are replaced ONCE (only if still empty: otherwise
--  the migration stops and asks for a manual decision).
-- =====================================================================
\set ON_ERROR_STOP on

-- Spark JDBC writes here first; one transaction then moves the rows into dw.
-- The dashboard role has no right on this schema.
CREATE SCHEMA IF NOT EXISTS stage;

SET search_path TO dw;

DO $$
DECLARE
  t        TEXT;
  has_rows BOOLEAN;
BEGIN
  FOREACH t IN ARRAY ARRAY['fact_state_live', 'fact_swing_prediction', 'fact_reconciliation'] LOOP
    IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = 'dw' AND table_name = t)
       AND NOT EXISTS (SELECT 1 FROM information_schema.columns
                       WHERE table_schema = 'dw' AND table_name = t AND column_name = 'run_id') THEN
      EXECUTE format('SELECT EXISTS (SELECT 1 FROM dw.%I)', t) INTO has_rows;
      IF has_rows THEN
        RAISE EXCEPTION 'dw.% already holds rows: migrate it by hand before applying 40-serving-runs.sql', t;
      END IF;
      IF t = 'fact_state_live' THEN
        DROP VIEW IF EXISTS dw.v_state_live_latest;
      END IF;
      EXECUTE format('DROP TABLE dw.%I', t);
      RAISE NOTICE 'replaced dw.% by its run-keyed version', t;
    END IF;
  END LOOP;
END $$;

-- ---------------------------------------------------------------- runs
CREATE TABLE IF NOT EXISTS live_run (
  run_id            TEXT        PRIMARY KEY,
  election_year     SMALLINT    NOT NULL REFERENCES dim_election(election_year),
  first_snapshot_ts TIMESTAMPTZ,
  last_snapshot_ts  TIMESTAMPTZ,
  states            SMALLINT,
  is_simulated      BOOLEAN     NOT NULL DEFAULT TRUE,
  published_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  CONSTRAINT ck_run_id CHECK (run_id ~ '^[A-Za-z0-9_.-]{1,80}$')
);

-- ------------------------------------------------------ live state per snapshot
-- Vote counts = latest cumulative snapshot per county, then summed (Gold
-- state_live): NEVER a sum of successive snapshots.
CREATE TABLE IF NOT EXISTS fact_state_live (
  run_id                 TEXT        NOT NULL REFERENCES live_run(run_id) ON DELETE CASCADE,
  snapshot_ts            TIMESTAMPTZ NOT NULL,
  state_po               CHAR(2)     NOT NULL REFERENCES dim_state(state_po),
  election_year          SMALLINT    NOT NULL,
  dem_votes              BIGINT      NOT NULL,
  rep_votes              BIGINT      NOT NULL,
  other_votes            BIGINT      NOT NULL,
  total_counted          BIGINT      NOT NULL,
  expected_total         BIGINT,
  expected_reliable      BOOLEAN     NOT NULL DEFAULT FALSE,
  pct_reporting          DOUBLE PRECISION,     -- NULL = "not available"
  counties_reporting     INTEGER,
  counties_expected      INTEGER,
  counties_reporting_pct DOUBLE PRECISION,
  margin_pct             DOUBLE PRECISION,
  leader                 TEXT,
  last_event_ts          TIMESTAMPTZ,
  is_final_snapshot      BOOLEAN     NOT NULL DEFAULT FALSE,
  is_simulated           BOOLEAN     NOT NULL DEFAULT TRUE,
  PRIMARY KEY (run_id, snapshot_ts, state_po),
  CONSTRAINT ck_live_totals CHECK (total_counted = dem_votes + rep_votes + other_votes),
  CONSTRAINT ck_live_pct CHECK (pct_reporting IS NULL OR pct_reporting BETWEEN 0 AND 100),
  CONSTRAINT ck_live_pct_only_if_reliable CHECK (pct_reporting IS NULL OR expected_reliable),
  CONSTRAINT ck_live_leader CHECK (leader IS NULL OR leader IN ('DEMOCRAT', 'REPUBLICAN', 'TIE'))
);
CREATE INDEX IF NOT EXISTS ix_fsl_run_state_ts ON fact_state_live(run_id, state_po, snapshot_ts DESC);

-- ------------------------------------------------------ ML: live and historical scores
CREATE TABLE IF NOT EXISTS fact_swing_prediction (
  run_id                  TEXT        NOT NULL REFERENCES live_run(run_id) ON DELETE CASCADE,
  snapshot_ts             TIMESTAMPTZ NOT NULL,
  state_po                CHAR(2)     NOT NULL REFERENCES dim_state(state_po),
  election_year           SMALLINT    NOT NULL,
  flip_probability        DOUBLE PRECISION CHECK (flip_probability BETWEEN 0 AND 1),
  predicted_flip          SMALLINT    CHECK (predicted_flip IN (0, 1)),
  prev_winner_party       TEXT,
  live_leader             TEXT,
  live_margin_pct         DOUBLE PRECISION,
  counties_reporting_pct  DOUBLE PRECISION,
  live_signal             TEXT,
  model_name              TEXT        NOT NULL,
  model_version           TEXT,
  mlflow_run_id           TEXT,
  threshold               DOUBLE PRECISION,
  scored_at               TIMESTAMPTZ NOT NULL,
  is_experimental         BOOLEAN     NOT NULL DEFAULT TRUE,
  PRIMARY KEY (run_id, snapshot_ts, state_po)
);

CREATE TABLE IF NOT EXISTS fact_flip_score (
  election_year     SMALLINT    NOT NULL REFERENCES dim_election(election_year),
  state_po          CHAR(2)     NOT NULL REFERENCES dim_state(state_po),
  flip_probability  DOUBLE PRECISION NOT NULL CHECK (flip_probability BETWEEN 0 AND 1),
  predicted_flip    SMALLINT    NOT NULL CHECK (predicted_flip IN (0, 1)),
  actual_flipped    SMALLINT    CHECK (actual_flipped IN (0, 1)),
  split             TEXT        NOT NULL CHECK (split IN ('train', 'test', 'not_used')),
  model_name        TEXT        NOT NULL,
  model_version     TEXT,
  mlflow_run_id     TEXT,
  is_experimental   BOOLEAN     NOT NULL DEFAULT TRUE,
  PRIMARY KEY (election_year, state_po)
);

-- ------------------------------------------------------ Lambda reconciliation
CREATE TABLE IF NOT EXISTS fact_reconciliation (
  run_id            TEXT        NOT NULL REFERENCES live_run(run_id) ON DELETE CASCADE,
  election_year     SMALLINT    NOT NULL,
  grain             TEXT        NOT NULL CHECK (grain IN ('state', 'county')),
  entity_key        TEXT        NOT NULL,             -- state_po or county_fips
  state_po          CHAR(2),
  batch_total       BIGINT,
  live_total        BIGINT,
  abs_diff          BIGINT,
  abs_diff_by_party BIGINT,
  rel_diff_pct      DOUBLE PRECISION,
  status            TEXT        NOT NULL CHECK (status IN ('MATCH', 'MISMATCH', 'MISSING_LIVE', 'MISSING_BATCH')),
  reason            TEXT        NOT NULL,
  computed_at       TIMESTAMPTZ,
  PRIMARY KEY (run_id, grain, entity_key)
);

-- ---------------------------------------------------------------- views
-- The run the dashboard shows by default: the last one published.
CREATE OR REPLACE VIEW v_current_run AS
SELECT * FROM live_run ORDER BY published_at DESC LIMIT 1;

-- Latest snapshot per state of the current run.
CREATE OR REPLACE VIEW v_state_live_latest AS
SELECT DISTINCT ON (f.state_po)
       f.*, s.state_name, s.electoral_votes
FROM fact_state_live f
JOIN v_current_run r ON r.run_id = f.run_id
JOIN dim_state s     ON s.state_po = f.state_po
ORDER BY f.state_po, f.snapshot_ts DESC;

-- Latest prediction per state of the current run.
CREATE OR REPLACE VIEW v_swing_latest AS
SELECT DISTINCT ON (p.state_po) p.*
FROM fact_swing_prediction p
JOIN v_current_run r ON r.run_id = p.run_id
ORDER BY p.state_po, p.snapshot_ts DESC;

-- Reconciliation in one line per run.
CREATE OR REPLACE VIEW v_reconciliation_summary AS
SELECT run_id,
       COUNT(*) FILTER (WHERE grain = 'county')                                  AS counties,
       COUNT(*) FILTER (WHERE grain = 'county' AND status = 'MATCH')             AS counties_match,
       COUNT(*) FILTER (WHERE grain = 'county' AND reason = 'unexplained')       AS counties_unexplained,
       COUNT(*) FILTER (WHERE grain = 'state'  AND status = 'MATCH')             AS states_match,
       COUNT(*) FILTER (WHERE grain = 'state')                                   AS states,
       MAX(computed_at)                                                          AS computed_at
FROM fact_reconciliation
GROUP BY run_id;

-- No GRANT needed: 20-roles.sh gave the read-only role SELECT on every
-- future table/view of schema dw (ALTER DEFAULT PRIVILEGES).
