-- =====================================================================
--  elections_dw : serving data warehouse (star schema) for the dashboard
--  Runs ONCE on the first start of an empty PostgreSQL volume, connected
--  to the POSTGRES_DB database (elections_dw).
--  Gold Delta tables (chunk 7) are published here by Spark JDBC (chunk 9).
-- =====================================================================
\set ON_ERROR_STOP on

CREATE SCHEMA IF NOT EXISTS dw;
SET search_path TO dw;

-- ---------------------------------------------------------------- dims
-- electoral_votes = 2012-2020 apportionment (2010 census), i.e. the one used
-- by the simulated 2020 night. 2000 (1990 census) and 2004/2008 (2000 census)
-- had different counts: never compute a historical electoral-college total
-- from this column. Maine and Nebraska split their votes by district; the
-- project works at state level and documents that simplification.
CREATE TABLE IF NOT EXISTS dim_state (
  state_po        CHAR(2)     PRIMARY KEY,
  state_fips      CHAR(2)     NOT NULL UNIQUE,
  state_name      TEXT        NOT NULL,
  census_region   TEXT        NOT NULL,
  electoral_votes SMALLINT    NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_county (
  county_fips     CHAR(5)     PRIMARY KEY,
  state_po        CHAR(2)     NOT NULL REFERENCES dim_state(state_po),
  county_name     TEXT        NOT NULL,
  population      BIGINT,
  median_income   NUMERIC(12,2),
  bachelor_rate   NUMERIC(6,4),           -- share of 25+ with bachelor or higher
  acs_year        SMALLINT,
  source          TEXT        NOT NULL DEFAULT 'census_acs5',
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  CONSTRAINT ck_county_fips CHECK (county_fips ~ '^[0-9]{5}$')
);
CREATE INDEX IF NOT EXISTS ix_dim_county_state ON dim_county(state_po);

CREATE TABLE IF NOT EXISTS dim_election (
  election_year   SMALLINT    PRIMARY KEY,
  office          TEXT        NOT NULL DEFAULT 'US PRESIDENT',
  election_date   DATE
);

-- ------------------------------------------------- facts : history (batch)
CREATE TABLE IF NOT EXISTS fact_state_history (
  election_year   SMALLINT    NOT NULL REFERENCES dim_election(election_year),
  state_po        CHAR(2)     NOT NULL REFERENCES dim_state(state_po),
  dem_votes       BIGINT      NOT NULL,
  rep_votes       BIGINT      NOT NULL,
  other_votes     BIGINT      NOT NULL,
  total_votes     BIGINT      NOT NULL,
  margin_pct      DOUBLE PRECISION,       -- (dem - rep) / total * 100
  winner_party    TEXT        NOT NULL,   -- DEMOCRAT | REPUBLICAN | OTHER
  PRIMARY KEY (election_year, state_po),
  CONSTRAINT ck_fsh_total CHECK (total_votes = dem_votes + rep_votes + other_votes)
);

-- county_fips has no FK to dim_county on purpose: a few MEDSL units (Alaska
-- districts, historical counties) have no ACS row. Chunk 5 documents them.
CREATE TABLE IF NOT EXISTS fact_county_history (
  election_year   SMALLINT    NOT NULL REFERENCES dim_election(election_year),
  county_fips     CHAR(5)     NOT NULL,
  state_po        CHAR(2)     NOT NULL REFERENCES dim_state(state_po),
  dem_votes       BIGINT      NOT NULL,
  rep_votes       BIGINT      NOT NULL,
  other_votes     BIGINT      NOT NULL,
  total_votes     BIGINT      NOT NULL,
  margin_pct      DOUBLE PRECISION,
  winner_party    TEXT        NOT NULL,
  PRIMARY KEY (election_year, county_fips),
  CONSTRAINT ck_fch_total CHECK (total_votes = dem_votes + rep_votes + other_votes)
);
CREATE INDEX IF NOT EXISTS ix_fch_state ON fact_county_history(state_po, election_year);

-- --------------------------------------------- facts : live (simulated stream)
-- One row per state and per snapshot of the simulation. Vote counts are the
-- latest cumulative snapshot per county, NEVER a sum of successive snapshots.
CREATE TABLE IF NOT EXISTS fact_state_live (
  snapshot_ts        TIMESTAMPTZ NOT NULL,
  state_po           CHAR(2)     NOT NULL REFERENCES dim_state(state_po),
  dem_votes          BIGINT      NOT NULL,
  rep_votes          BIGINT      NOT NULL,
  other_votes        BIGINT      NOT NULL,
  total_counted      BIGINT      NOT NULL,
  expected_total     BIGINT,
  expected_reliable  BOOLEAN     NOT NULL DEFAULT FALSE,
  pct_reporting      DOUBLE PRECISION,   -- NULL = "not available"
  margin_pct         DOUBLE PRECISION,
  leader             TEXT,               -- DEMOCRAT | REPUBLICAN | TIE
  counties_reporting INTEGER,
  last_event_ts      TIMESTAMPTZ,
  is_simulated       BOOLEAN     NOT NULL DEFAULT TRUE,
  PRIMARY KEY (snapshot_ts, state_po),
  CONSTRAINT ck_pct CHECK (pct_reporting IS NULL OR pct_reporting BETWEEN 0 AND 100),
  CONSTRAINT ck_pct_only_if_reliable CHECK (pct_reporting IS NULL OR expected_reliable)
);
CREATE INDEX IF NOT EXISTS ix_fsl_state_ts ON fact_state_live(state_po, snapshot_ts DESC);

-- Latest snapshot per state: what the dashboard shows first.
CREATE OR REPLACE VIEW v_state_live_latest AS
SELECT DISTINCT ON (state_po) *
FROM fact_state_live
ORDER BY state_po, snapshot_ts DESC;

-- ------------------------------------------------- facts : ML predictions
CREATE TABLE IF NOT EXISTS fact_swing_prediction (
  scored_at         TIMESTAMPTZ NOT NULL,
  election_year     SMALLINT    NOT NULL,
  state_po          CHAR(2)     NOT NULL REFERENCES dim_state(state_po),
  flip_probability  DOUBLE PRECISION NOT NULL CHECK (flip_probability BETWEEN 0 AND 1),
  predicted_flip    SMALLINT    NOT NULL CHECK (predicted_flip IN (0, 1)),
  model_name        TEXT        NOT NULL,
  model_version     TEXT,
  mlflow_run_id     TEXT,
  is_experimental   BOOLEAN     NOT NULL DEFAULT TRUE,
  PRIMARY KEY (scored_at, election_year, state_po)
);

-- --------------------------------------------- Lambda reconciliation (batch vs live)
CREATE TABLE IF NOT EXISTS fact_reconciliation (
  run_ts          TIMESTAMPTZ NOT NULL,
  election_year   SMALLINT    NOT NULL,
  grain           TEXT        NOT NULL CHECK (grain IN ('state', 'county')),
  entity_key      TEXT        NOT NULL,  -- state_po or county_fips
  batch_total     BIGINT,
  live_total      BIGINT,
  abs_diff        BIGINT,
  rel_diff_pct    DOUBLE PRECISION,
  status          TEXT        NOT NULL
                  CHECK (status IN ('MATCH', 'MISMATCH', 'MISSING_LIVE', 'MISSING_BATCH')),
  PRIMARY KEY (run_ts, grain, entity_key)
);

-- ------------------------------------------------- data quality & freshness
CREATE TABLE IF NOT EXISTS dq_metrics (
  run_id              TEXT        NOT NULL,
  run_ts              TIMESTAMPTZ NOT NULL DEFAULT now(),
  dataset             TEXT        NOT NULL,
  layer               TEXT        NOT NULL CHECK (layer IN ('bronze', 'silver', 'gold')),
  rows_in             BIGINT      NOT NULL,
  rows_valid          BIGINT      NOT NULL,
  rows_quarantined    BIGINT      NOT NULL,
  duplicates_removed  BIGINT      NOT NULL DEFAULT 0,
  rule_failures       JSONB,               -- {"fips_ok": 12, "sum_ok": 3, ...}
  gx_success          BOOLEAN,
  PRIMARY KEY (run_id, dataset)
);

CREATE TABLE IF NOT EXISTS pipeline_freshness (
  dataset          TEXT        PRIMARY KEY,
  last_success_ts  TIMESTAMPTZ NOT NULL,
  last_event_ts    TIMESTAMPTZ,
  row_count        BIGINT
);

-- ---------------------------------------------------------------- seeds
INSERT INTO dim_election (election_year, election_date) VALUES
  (2000, '2000-11-07'), (2004, '2004-11-02'), (2008, '2008-11-04'),
  (2012, '2012-11-06'), (2016, '2016-11-08'), (2020, '2020-11-03')
ON CONFLICT (election_year) DO NOTHING;

INSERT INTO dim_state (state_po, state_fips, state_name, census_region, electoral_votes) VALUES
  ('AL','01','Alabama','South',9),            ('AK','02','Alaska','West',3),
  ('AZ','04','Arizona','West',11),            ('AR','05','Arkansas','South',6),
  ('CA','06','California','West',55),         ('CO','08','Colorado','West',9),
  ('CT','09','Connecticut','Northeast',7),    ('DE','10','Delaware','South',3),
  ('DC','11','District of Columbia','South',3),('FL','12','Florida','South',29),
  ('GA','13','Georgia','South',16),           ('HI','15','Hawaii','West',4),
  ('ID','16','Idaho','West',4),               ('IL','17','Illinois','Midwest',20),
  ('IN','18','Indiana','Midwest',11),         ('IA','19','Iowa','Midwest',6),
  ('KS','20','Kansas','Midwest',6),           ('KY','21','Kentucky','South',8),
  ('LA','22','Louisiana','South',8),          ('ME','23','Maine','Northeast',4),
  ('MD','24','Maryland','South',10),          ('MA','25','Massachusetts','Northeast',11),
  ('MI','26','Michigan','Midwest',16),        ('MN','27','Minnesota','Midwest',10),
  ('MS','28','Mississippi','South',6),        ('MO','29','Missouri','Midwest',10),
  ('MT','30','Montana','West',3),             ('NE','31','Nebraska','Midwest',5),
  ('NV','32','Nevada','West',6),              ('NH','33','New Hampshire','Northeast',4),
  ('NJ','34','New Jersey','Northeast',14),    ('NM','35','New Mexico','West',5),
  ('NY','36','New York','Northeast',29),      ('NC','37','North Carolina','South',15),
  ('ND','38','North Dakota','Midwest',3),     ('OH','39','Ohio','Midwest',18),
  ('OK','40','Oklahoma','South',7),           ('OR','41','Oregon','West',7),
  ('PA','42','Pennsylvania','Northeast',20),  ('RI','44','Rhode Island','Northeast',4),
  ('SC','45','South Carolina','South',9),     ('SD','46','South Dakota','Midwest',3),
  ('TN','47','Tennessee','South',11),         ('TX','48','Texas','South',38),
  ('UT','49','Utah','West',6),                ('VT','50','Vermont','Northeast',3),
  ('VA','51','Virginia','South',13),          ('WA','53','Washington','West',12),
  ('WV','54','West Virginia','South',5),      ('WI','55','Wisconsin','Midwest',10),
  ('WY','56','Wyoming','West',3)
ON CONFLICT (state_po) DO NOTHING;

-- Sanity check at init time: the 2012-2020 electoral college has 538 votes.
DO $$
BEGIN
  IF (SELECT sum(electoral_votes) FROM dim_state) <> 538 THEN
    RAISE EXCEPTION 'dim_state electoral votes must sum to 538';
  END IF;
END $$;
