# Data dictionary — sources (raw layer)

**Project:** US Elections Lakehouse · **Author:** Yassine FARAH

Part 1 of the project data dictionary. It describes the sources **as received**. Chunks 5, 7 and 12 add the Bronze, Silver and Gold tables.

All sources are public and aggregated at county or state level. **No personal data** is processed.

> Exact counts (rows, anomalies, national gaps) come from `reports/profiling/profile_medsl.md` and `profile_census.md`. Quote them from there, never from this page.

---

## S1. MEDSL — County Presidential Election Returns 2000–2024

| Item | Value |
|---|---|
| Producer | MIT Election Data and Science Lab (MEDSL) |
| Identifier | Harvard Dataverse `doi:10.7910/DVN/VOQCHQ`, **version 20.0** (released 2026-02-25), pinned in `scripts/download_medsl.py` |
| File | `countypres_2000-2024.csv` (Dataverse file id 13573089, 10,222,208 bytes, MD5 `bd6661282936006b4ef4f5ee71418f3e`) |
| License | CC0 1.0 (public domain) |
| Access | Free, but behind a Dataverse **guestbook** form (name, e-mail). It's downloaded once by hand, then verified and registered by the script. |
| Format | CSV, comma-separated, UTF-8, one header row |
| Grain | election year × county × candidate × vote mode |
| Volume | **94,151 rows**, 12 columns (Dataverse metadata). That's about 94 thousand, not "hundreds of thousands". |
| Years | 2000, 2004, …, 2024. The project uses 2000–2020 (`ELECTION_YEARS`). Bronze keeps 2024 too; Silver filters it out. |
| Raw location | `data/raw/medsl/countypres_2000-2024.csv` → NiFi → `s3a://bronze/landing/medsl/` |
| Acquisition | `bash scripts/lake.sh data-medsl` (MD5 check against Dataverse, provenance manifest) |
| Update frequency | Static, but the dataset is re-released often (versions 18 → 20 in Jan–Feb 2026). Hence the pinned version. |

Column order in the file is `state, county_name, year, state_po, county_fips, office, candidate, party, candidatevotes, totalvotes, version, mode`. **Bronze must select columns by name.**

| Column | Type (raw) | Meaning | Known issues → Silver rule (chunk 5) |
|---|---|---|---|
| `year` | integer | Election year | 2024 present → Silver keeps `ELECTION_YEARS` only |
| `state` | text | State name in capitals | — |
| `state_po` | text(2) | USPS state code | Checked against the 50 states + DC |
| `county_name` | text | County name in capitals | Not a key: names repeat across states |
| `county_fips` | number | County FIPS **without the leading zero** (`1001` = Autauga, AL) | 52 rows missing. Values up to `2938000` (7-digit city codes such as Kansas City, MO). Rule: zero-pad 1–5 digits to 5. Anything else → quarantine. Alaska = election districts → state level only. |
| `office` | text | `US PRESIDENT` | Filter on it |
| `candidate` | text | Candidate name | Not a key (spelling changes between years) |
| `party` | text | `DEMOCRAT`, `REPUBLICAN`, `LIBERTARIAN`, `GREEN`, `OTHER`, … | Mapped to DEMOCRAT / REPUBLICAN / OTHER |
| `candidatevotes` | integer | Votes for the candidate in this mode | 37 rows missing. Missing, non-numeric or negative → quarantine. |
| `totalvotes` | integer | Total votes cast in the county | Can be 0. Control column only: Silver recomputes the total from candidate votes. |
| `version` | date as number | MEDSL release (`20260225`) | Kept for lineage |
| `mode` | text | `TOTAL`, or a breakdown (`ELECTION DAY`, `ABSENTEE`, `EARLY VOTING`, `PROVISIONAL`, …) | **Mode rule:** if a county has `TOTAL` rows for a year, use only them. Otherwise sum all modes. Never add `TOTAL` and breakdown rows together. |

**Natural key in Silver:** `(year, county_fips, party_group)`, after the mode rule and the party mapping.

**Measured on the pinned file** (`reports/profiling/profile_medsl.md`, 2026-11-25):

| Fact | 2000–2020 (project scope) | 2024 (Bronze only) |
|---|---|---|
| Rows | 72,617 | 21,534 |
| Duplicates on the natural key / exact duplicates | 0 / 0 | 1,522 / 166 |
| Rows with an empty `mode` | 0 | 2,795 (ID, NC, RI, TX, UT, WA, WI, WV, WY) |
| Counties with TOTAL + breakdown / breakdown only | 28 / 849 (all 2020) | 729 / 376 |
| `totalvotes` ≠ sum of candidates after the mode rule | **0** of all county-years | 197 (sum = exactly 2 × total: mixed row types) |
| Missing `candidatevotes` | 0 | 37 |
| Missing FIPS | 52 | 0 |
| Non-standard FIPS | 21 (Kansas City, MO = `2938000`, every year) | Kansas City as `36000`, which has the prefix of the wrong state |
| National total vs FEC | within 0.22 % every year | +4.32 % (the 2024 double counting) |

**Kansas City, MO** is reported as its own unit, apart from the counties it spans (Jackson, Clay, Platte, Cass). Its votes count in the Missouri **state** total but can't be allocated to a county, so they're quarantined at county grain (chunk 5).
**2024** has its own problems (empty modes, duplicates, double-counted counties). It stays in Bronze for lineage and is never used downstream.

---

## S2. US Census Bureau — American Community Survey, 5-year estimates

| Item | Value |
|---|---|
| Producer | US Census Bureau |
| Endpoint | `https://api.census.gov/data/{vintage}/acs/acs5` |
| Query | `get=NAME,<variables>&for=county:*&in=state:*` (all counties in one call) |
| Vintages used | 2012, 2016, 2020 (see "why" below) |
| License | Public domain (US federal government work) |
| Access | **API key required** (free, by e-mail at https://api.census.gov/data/key_signup.html). Without one, the API redirects to `missing_key.html`. |
| Format | JSON array of arrays. The first row is the header, and every value is a **string**. |
| Grain | vintage × county |
| Volume | About 3,200–3,250 rows per vintage, Puerto Rico included |
| Raw location | `data/raw/census/acs5_{vintage}_county.json` → `s3a://bronze/landing/census/` |
| Acquisition | NiFi `InvokeHTTP` (chunk 3). `bash scripts/lake.sh data-census` is used for profiling and as a fallback. |
| Key handling | `CENSUS_API_KEY` in `.env` only. Never printed, logged or written to the manifest (test C2-04). |

| Variable | Meaning | Silver rule |
|---|---|---|
| `NAME` | "County, State" label | Kept as a label only |
| `B01003_001E` | Total population | Cast to bigint |
| `B19013_001E` | Median household income, in dollars of the vintage | Cast to double. **Not comparable across vintages without inflation adjustment** (documented limit). |
| `B15003_001E` | Population aged 25 and over (education universe) | Denominator |
| `B15003_022E` | Bachelor's degree | Numerator |
| `B15003_023E` | Master's degree | Numerator |
| `B15003_024E` | Professional school degree | Numerator |
| `B15003_025E` | Doctorate degree | Numerator |
| `state`, `county` | 2-digit and 3-digit FIPS parts | `county_fips = state ‖ county` (5 digits) |

Derived in Silver: `bachelor_rate = (022E + 023E + 024E + 025E) / 001E`. It's NULL when the denominator is 0 or missing, or when any part is an annotation code.

**Census annotation codes:** negative values such as `-666666666`, `-999999999`, `-888888888` or `-222222222` are flags ("estimate not available", etc.), never real values. Silver turns them into NULL.

**Why vintages 2012 / 2016 / 2020**
- Table B15003 exists in the ACS 5-year from the 2012 vintage onwards.
- One vintage per election keeps ML features "known before the election" (no leakage).
- 2020 is the last vintage with the 8 historical **Connecticut counties** (`09001`–`09015`). From 2022 the Census uses 9 planning regions (`09110`–`09190`), which no longer join with MEDSL county FIPS.
- County boundaries change over time: Shannon County SD (`46113`) became Oglala Lakota (`46102`) in 2015, and Bedford city VA (`51515`) merged into Bedford County (`51019`) in 2013. The join rules for these cases are in chunk 5.

---

## S3. Simulated live results (chunk 4)

One JSON event per cumulative county update, produced by `producer/simulator.py` by replaying the official 2020 MEDSL county results. **This is a reproducible simulation, not an official live feed.** Every event carries `source = "simulator"` and `is_simulated = true`.

| Field | Type | Meaning | Silver rule (chunk 5) |
|---|---|---|---|
| `run_id` | string | Replay identifier (first key so it survives malformed truncation) | Lineage |
| `event_id` | string | Unique event ID (`<run_id>-<year>-<fips>-<seq>`) | Non-null; dedup key in Silver |
| `event_ts` | string | ISO-8601 UTC timestamp of the simulated update | Cast to timestamp |
| `election_year` | integer | Election year (`2020`) | Must be in `ELECTION_YEARS` |
| `update_seq` | integer | Monotonic snapshot sequence `1..N` per county | Ordering key for latest snapshot (never sum snapshots) |
| `state_po` | string | 2-letter USPS state code | Checked against 50 states + DC |
| `county_fips` | string | 5-digit county FIPS (also Kafka partition key) | Must match `^\d{5}$` and state prefix |
| `county_name` | string | County label | Display only |
| `votes_dem`, `votes_rep`, `votes_other` | long | Cumulative votes so far for each group | Must be `>= 0` |
| `total_votes_counted` | long | Cumulative total counted so far | Must equal `votes_dem + votes_rep + votes_other` |
| `expected_total_votes` | long / null | Turnout estimate (present for ~70% of counties) | Must be `>= total_votes_counted` when `expected_reliable = true` |
| `expected_reliable` | boolean | Whether `expected_total_votes` is reliable | Drives `pct_reporting` availability |
| `pct_reporting` | double / null | `round(100 * total / expected, 1)` when reliable, else `null` | Must be in `[0, 100]` when non-null |
| `source` | string | Producer identifier (`simulator`, `curl-test`, …) | Lineage |
| `is_simulated` | boolean | Always `true` for simulated stream | Surfaced in dashboard banner |
| `injected_fault` | string / null | Fault label on intentionally corrupted events | Audit/demo only |

---

## B1. Bronze live Delta tables (chunk 4)

Append-only (`delta.appendOnly = true`), partitioned by `ingest_date`, fed continuously by `spark/jobs/stream_bronze.py` (service `stream-bronze`):

- `s3a://bronze/election_live` ← Kafka topic `election_results` (checkpoint `s3a://bronze/_checkpoints/election_live`)
- `s3a://bronze/election_live_dlq` ← Kafka topic `election_results_dlq` (checkpoint `s3a://bronze/_checkpoints/election_live_dlq`)

| Column | Type | Meaning |
|---|---|---|
| `kafka_key` | string | Kafka message key (`county_fips`, or empty on DLQ) |
| `raw_json` | string | Untouched message payload as received |
| `kafka_topic` | string | Source Kafka topic |
| `kafka_partition` | integer | Kafka partition |
| `kafka_offset` | long | Kafka offset |
| `kafka_ts` | timestamp | Broker timestamp |
| `nifi_received_ts` | string | `nifi.received_ts` Kafka header stamped by NiFi |
| `dlq_reason` | string | `dlq.reason` Kafka header (populated on DLQ rows) |
| `ingestion_ts` | timestamp | Spark Bronze write timestamp (UTC) |
| `ingest_date` | date | Partition column (UTC date) |
| `source` | string | `kafka:<topic>` |

---

## B2. Bronze batch Delta tables (chunk 5)

Append-only (`delta.appendOnly = true`), partitioned by `_ingest_date`, every raw column kept as **text** (`inferSchema` disabled) plus lineage columns (`_source`, `_source_file`, `_ingest_date`, `_ingestion_ts`):

- `s3a://bronze/medsl_history` ← `s3a://bronze/landing/medsl/ingest_date=<latest>/countypres_*.csv` (`jobs/bronze_history.py`)
- `s3a://bronze/census_acs` ← `s3a://bronze/landing/census/ingest_date=<latest>/acs5_<vintage>_county.json` (`jobs/bronze_census.py`)

---

## Silver tables & quality quarantine (chunk 5)

| Table | Path | Grain / Key | Mode | Producer |
|---|---|---|---|---|
| `silver.history_county` | `s3a://silver/history_county` | `(election_year, state_po, county_fips)` | Batch overwrite (partitioned by `election_year`) | `jobs/silver_history.py` |
| `silver.history_noncounty` | `s3a://silver/history_noncounty` | `(election_year, state_po, unit_name, raw_fips)` | Batch overwrite | `jobs/silver_history.py` |
| `silver.census_county` | `s3a://silver/census_county` | `(vintage, county_fips)` | Batch overwrite (partitioned by `vintage`) | `jobs/silver_census.py` |
| `silver.live_county_events` | `s3a://silver/live_county_events` | `event_id` | Streaming insert-only `MERGE` | `jobs/silver_live.py` |
| `silver.live_county_current` | `s3a://silver/live_county_current` | `(run_id, election_year, county_fips)` | Streaming `MERGE` (`s.update_seq > t.update_seq`) | `jobs/silver_live.py` |
| `silver._quarantine/<dataset>` | `s3a://silver/_quarantine/{medsl_history,census_acs,live_events}` | Rejected row + `dq_failed_rules` | Append | All Silver jobs |
| `silver._dq_metrics` | `s3a://silver/_dq_metrics` | `(run_id, dataset)` | Append (mirrored to `dw.dq_metrics` + `/reports/dq/`) | `lakehouse/dq.py` |

### Key Silver rules enforced

1. **MEDSL (`medsl_rules` + `apply_mode_rule` + `remap_fips`)**:
   - Zero-pad 1–5 digit FIPS; harmonize `46113 → 46102` (Oglala Lakota, SD) and `51515 → 51019` (Bedford, VA).
   - Non-county units (missing FIPS, 7-digit city codes like Kansas City `2938000`) routed to `history_noncounty` so state totals match official totals without polluting county joins; Alaska (`AK`) flagged `unit_type = 'district'`.
   - Mode rule: keep `TOTAL` if present for the unit-year, otherwise sum breakdown modes (`mode_used = 'SUM_OF_MODES'`).
   - Hard errors (`year_valid`, `office_president`, `state_valid`, `votes_numeric`, `votes_non_negative`, `fips_matches_state`) quarantined with `dq_failed_rules`.
2. **Census ACS (`census_rules` + `census_typed` + `census_dedup_after_remap`)**:
   - Negative sentinel codes (`-666666666`, `-999999999`, …) converted to `NULL` before computing `bachelor_rate`.
   - Out-of-scope territories (`72` = Puerto Rico) excluded before validation; remapped collisions (Bedford city → Bedford County) deduplicated keeping the target county's original row.
3. **Live stream (`live_rules` + `dedup_events` + `latest_per_county`)**:
   - 13 distributed rules (`json_object`, `event_id_present`, `event_ts_valid`, `election_year_valid`, `update_seq_positive`, `state_valid`, `fips_format`, `fips_matches_state`, `votes_non_negative`, `sum_consistent`, `pct_range`, `pct_requires_reliable_expected`, `within_expected`) evaluated **before** deduplication and snapshot selection.
   - Two-level deduplication by `event_id` (within micro-batch + anti-join/insert-only `MERGE`).
   - Latest cumulative snapshot per `(run_id, election_year, county_fips)` via `MERGE WHEN MATCHED AND s.update_seq > t.update_seq` — snapshots replace, never sum, and late out-of-order events are ignored and counted.


## Q1. Great Expectations validation results (chunk 6)

GX 0.18.21 validates **bounded** pandas batches (hard cap 200,000 rows in
`lakehouse/gx_suites.py`); the Spark rules of chunk 5 remain the barrier on 100 % of the rows.

| Suite | Dataset | Bound | Expectations | Expected outcome |
|---|---|---|---|---|
| `silver_history_county` | `silver.history_county` | already aggregated (18,917 rows) | 19 | success |
| `silver_census_county` | `silver.census_county` | already aggregated (9,427 rows) | 12 | success |
| `silver_live_current` | `silver.live_county_current` | one simulation run | 18 | success |
| `silver_live_events_sample` | `silver.live_county_events` | `orderBy(rand(42)).limit(5000)` of one run | 18 | success |
| `quarantine_negative_control` | `silver._quarantine/live_events` | one run, re-parsed from `raw_json` | 16 | **failure**, every row caught |

Derived columns computed in pandas before validation (GX has no built-in for them):
`sum_gap = total - dem - rep - other` (expected `{0}`), `fips_state` (first 2 digits of
`county_fips`) == `state_fips` (reference FIPS of `state_po`), `control_gap_pct`
(`|medsl_totalvotes - total_votes| / medsl_totalvotes * 100`, history only), `_row` (row id).

**`dw.gx_validations`** (PostgreSQL, `postgres/init/30-gx-validations.sql`) — one row per suite and run, PK `(run_id, suite)`:

| Column | Type | Meaning |
|---|---|---|
| `run_id` | text | One `gx_validate.py` execution (`gx-YYYYMMDDTHHMMSS`, UTC) |
| `run_ts` | timestamptz | Insert time |
| `suite`, `dataset` | text | Suite name and Silver dataset validated |
| `live_run_id` | text | Simulation run validated (live suites only, NULL otherwise) |
| `rows_validated` | bigint | Rows in the bounded batch |
| `evaluated`, `successful` | int | Expectations evaluated / successful (`successful <= evaluated`) |
| `success_percent` | double | 0–100 |
| `success` | boolean | GX verdict |
| `expected_success` | boolean | `FALSE` only for the negative control |
| `outcome_ok` | boolean | Verdict as expected (negative control: also every row caught) |
| `failed_expectations` | jsonb | Type, column, unexpected count, examples of each failed expectation |
| `data_docs_path` | text | Host path of the HTML Data Docs |

**`dw.v_gx_latest`** — latest row per suite (`DISTINCT ON (suite) … ORDER BY run_ts DESC`), readable by `dashboard_ro` (default privileges from `20-roles.sh`).

Files: HTML `reports/gx/gx/uncommitted/data_docs/local_site/index.html`, JSON
`reports/gx/summary/gx-<ts>.json` (git-ignored, rebuilt from code).

---

## G1–G8. Gold business tables, OLAP cube & Lambda reconciliation (chunk 7)

All Gold transformations are declarative Spark SQL files in `spark/sql/gold/*.sql`, executed via `lakehouse/sql.py` with named parameter markers (`:run_id`, `:snapshot_seconds`).

| Table | Path | Grain / Key | Mode | SQL file / Producer |
|---|---|---|---|---|
| `gold.state_history` | `s3a://gold/state_history` | `(election_year, state_po)` | Batch overwrite | `spark/sql/gold/state_history.sql` (`jobs/gold_batch.py`) |
| `gold.county_history` | `s3a://gold/county_history` | `(election_year, county_fips)` | Batch overwrite (partitioned by `election_year`) | `spark/sql/gold/county_history.sql` (`jobs/gold_batch.py`) |
| `gold.county_features` | `s3a://gold/county_features` | `(vintage, county_fips)` | Batch overwrite (partitioned by `vintage`) | `spark/sql/gold/county_features.sql` (`jobs/gold_batch.py`) |
| `gold.election_cube` | `s3a://gold/election_cube` | `(election_year, census_region, state_po, size_band, income_band)` | Batch overwrite (partitioned by `election_year`) | `spark/sql/gold/election_cube.sql` (`jobs/gold_batch.py`) |
| `gold.state_live` | `s3a://gold/state_live` | `(run_id, election_year, snapshot_ts, state_po)` | Per-run `replaceWhere` (partitioned by `run_id`) | `spark/sql/gold/state_live.sql` (`jobs/gold_live.py`) |
| `gold.county_live_final` | `s3a://gold/county_live_final` | `(run_id, election_year, county_fips)` | Per-run `replaceWhere` (partitioned by `run_id`) | `spark/sql/gold/county_live_final.sql` (`jobs/gold_live.py`) |
| `gold.reconciliation_county` | `s3a://gold/reconciliation_county` | `(run_id, election_year, county_fips)` | Per-run `replaceWhere` (partitioned by `run_id`) | `spark/sql/gold/reconciliation_county.sql` (`jobs/gold_live.py`) |
| `gold.reconciliation_state` | `s3a://gold/reconciliation_state` | `(run_id, election_year, state_po)` | Per-run `replaceWhere` (partitioned by `run_id`) | `spark/sql/gold/reconciliation_state.sql` (`jobs/gold_live.py`) |

### Key Gold business rules

1. **Official state totals (`state_history`)**:
   - Sums `silver.history_county` (`votes_in_counties`) and `silver.history_noncounty` (`votes_outside_counties`, e.g. statewide write-ins, overseas ballots, Kansas City MO) so state totals match official totals.
   - `margin_pct = round((dem_votes - rep_votes) / total_votes * 100, 4)` (`> 0` = Democratic lead); `swing_pts` and `flipped` compare each state against its previous presidential election via `LAG(...) OVER (PARTITION BY state_po ORDER BY election_year)`.
2. **Analytical cube (`election_cube`)**:
   - Pre-aggregates 12 levels in one pass via `GROUP BY election_year, ROLLUP(census_region, state_po), CUBE(size_band, income_band)`.
   - Joins `gold.county_features` only when `is_county_equivalent = true` (so Alaska house districts `02001`–`02040` never collide with Census boroughs); elections `<= 2012` use the `2012` ACS vintage for demographic bands.
3. **Anti double-counting rule (`state_live`)**:
   - Live events carry cumulative counts. For each regular event-time grid step `snapshot_ts` (`:snapshot_seconds`, default 30 s) and each county, `ROW_NUMBER() OVER (PARTITION BY snapshot_ts, county_fips ORDER BY update_seq DESC, event_ts_parsed DESC) = 1` selects the single latest snapshot known at `snapshot_ts`, and only then sums counties into a state.
   - State `pct_reporting` is populated **only** when every expected county (`total_votes > 0` in batch Silver) has reported with `expected_reliable = true`; otherwise `pct_reporting` is `NULL` (`counties_reporting_pct` provides county coverage progress at all times).
4. **Lambda reconciliation (`reconciliation_county` & `reconciliation_state`)**:
   - Compares batch 2020 county results (`silver.history_county`) against final live county results (`gold.county_live_final`) and simulator ground truth (`truth.csv`), assigning `status` (`MATCH`, `MISMATCH`, `MISSING_LIVE`, `MISSING_BATCH`) and an explicit `reason` (`exact`, `zero_vote_county_not_simulated`, `live_not_received_yet`, `live_not_final`, `batch_vs_simulator_rule_difference`, `not_in_simulation`, `not_in_batch_silver`, `no_truth_file`, `unexplained`).
   - At state grain (`reconciliation_state`), compares county sums like-for-like and reports `batch_votes_outside_counties` separately so non-county ballots are explained rather than misreported as live errors.
   - Written evidence report: `reports/reconciliation/<run_id>.md` (and `.json`) cross-checks injected simulator faults (`manifest.json`) against observed Bronze/Quarantine/Silver/DLQ counts.

---

## M1–M3. Machine learning tables & MLflow registry (chunk 8)

| Table | Path | Grain / Key | Mode | Producer |
|---|---|---|---|---|
| `gold.ml_features` | `s3a://gold/ml_features` | `(election_year, state_po)` | Batch overwrite (partitioned by `election_year`) | `spark/sql/gold/ml_features.sql` (`jobs/train_flip_model.py`) |
| `gold.state_flip_scores` | `s3a://gold/state_flip_scores` | `(election_year, state_po)` | Batch overwrite (partitioned by `election_year`) | `jobs/train_flip_model.py` |
| `gold.state_predictions` | `s3a://gold/state_predictions` | `(run_id, election_year, snapshot_ts, state_po)` | Per-run `replaceWhere` (partitioned by `run_id`) | `jobs/predict_live.py` |

### Key ML & MLOps rules

1. **Zero target leakage (`gold.ml_features`)**:
   - Label: `label = CAST(flipped AS INT)` (`1` if state's winning party changed vs `Y-4`, `0` otherwise).
   - Every predictor of row `Y` uses only `Y-4` and `Y-8` (`prev_margin_pct`, `prev2_margin_pct`, `margin_trend`, `abs_prev_margin`, `prev_two_party_margin_pct`, `prev_other_share_pct`, `prev_turnout_growth`, `prev_winner_dem`) and the latest ACS vintage published before `Y` (`log_population`, `income_k`, `bachelor_rate`, `census_region`; flagged by `acs_published_before_election`).
   - `FORBIDDEN_FEATURES` in `lakehouse/ml.py` blocks any target-year column at import time, in unit tests (`test_ml.py`), and in `inspect_ml.py` (`T12b`).
2. **Temporal validation & class balancing**:
   - Split strictly by election year: train `2008, 2012, 2016`, test `2020` (`test_year > max(train_years)`).
   - Four candidates (`rf_depth3`, `rf_depth5`, `gbt_depth2`, `gbt_depth3`) are compared via rolling temporal folds inside the training years (`[2008] -> 2012`, `[2008, 2012] -> 2016`) using balanced class weights computed on the training fold only; `2020` is evaluated **once** and compared against two naive baselines (`never_flip` and `close_prev_margin_lt_5`).
3. **MLflow tracking & registry (`http://localhost:5000`)**:
   - PostgreSQL backend store (`mlflow` database) + proxied MinIO artifact store (`s3://mlflow/artifacts`).
   - Experiment `us-elections-flip`: logs parent run + 4 nested candidate runs, Delta dataset version (`dataset_delta_version`), JSON reports, Markdown model card (`reports/ml/flip-<ts>.md`), and registers `state_flip_classifier` with alias `@current`.
   - `jobs/predict_live.py` loads `models:/state_flip_classifier@current` and pairs the pre-election flip probability with the live snapshot signal (`previous winner leading`, `other party leading`, `not reporting`).

---

## W1–W8. PostgreSQL serving warehouse (`dw` & `stage` schemas, chunk 9)

Gold Delta tables are published atomically to PostgreSQL (`elections_dw`) by `jobs/publish_dw.py`: Spark JDBC writes to `stage.<table>` (unreadable by `dashboard_ro`), and a single PostgreSQL transaction swaps/upserts the rows into `dw.<table>` and updates `dw.pipeline_freshness`.

| Table / View | Primary Key / Grain | Scope | Source Gold Table / View Definition |
|---|---|---|---|
| `dw.dim_state` | `state_po` (51 rows, seeded in chunk 1) | Static seed | `postgres/init/10-elections-dw.sql` |
| `dw.dim_election` | `election_year` (6 rows: 2000–2020) | Static seed | `postgres/init/10-elections-dw.sql` |
| `dw.dim_county` | `county_fips` (upserted on conflict) | `batch` | `gold.county_features` (latest ACS vintage) |
| `dw.fact_state_history` | `(election_year, state_po)` | `batch` | `gold.state_history` |
| `dw.fact_county_history` | `(election_year, county_fips)` | `batch` | `gold.county_history` |
| `dw.fact_flip_score` | `(election_year, state_po)` | `batch` | `gold.state_flip_scores` |
| `dw.live_run` | `run_id` (upserted on conflict) | `live` | Aggregated from `gold.state_live` |
| `dw.fact_state_live` | `(run_id, snapshot_ts, state_po)` | `live` | `gold.state_live` (with `ck_live_totals`, `ck_live_pct`, `ck_live_pct_only_if_reliable`) |
| `dw.fact_swing_prediction` | `(run_id, snapshot_ts, state_po)` | `live` | `gold.state_predictions` |
| `dw.fact_reconciliation` | `(run_id, grain, entity_key)` | `live` | `gold.reconciliation_county` ∪ `gold.reconciliation_state` |
| `dw.v_current_run` | Latest published `run_id` | View | `SELECT * FROM dw.live_run ORDER BY published_at DESC LIMIT 1` |
| `dw.v_state_live_latest` | `state_po` (latest snapshot of current run) | View | `DISTINCT ON (state_po)` over `fact_state_live` ⋈ `v_current_run` ⋈ `dim_state` |
| `dw.v_swing_latest` | `state_po` (latest prediction of current run) | View | `DISTINCT ON (state_po)` over `fact_swing_prediction` ⋈ `v_current_run` |
| `dw.v_reconciliation_summary` | `run_id` | View | Summary counts (`counties`, `counties_match`, `counties_unexplained`, `states_match`, `states`) |

### Airflow orchestration (`http://localhost:8080`)

- **Spark job runner (`spark/runner/server.py`, service `spark-runner`)**: internal-only HTTP service (`:8099`, Bearer token `SPARK_RUNNER_TOKEN`, strict job allowlist `ALLOWED_JOBS`, no shell, refuses streaming modes `--watch` and `silver_live` without `--once`).
- **DAGs (`airflow/dags/`)**:
  1. `batch_pipeline` (`schedule=None`): `check_sources` → `[ingest_medsl_to_bronze, ingest_census_to_bronze]` → `run_silver_batch` → `run_data_quality` (Great Expectations gate **before** Gold) → `run_gold_batch` → `train_mllib_model` → `log_mlflow` → `publish_gold_to_postgres` → `check_warehouse`.
  2. `refresh_serving` (`schedule=timedelta(minutes=10)`): `live_data_changed` (`ShortCircuitOperator`) → `verify_gold_tables` → `build_gold_live` → `score_live_run` → `refresh_dw_tables` → `record_freshness`.
  3. `lakehouse_maintenance` (`schedule="0 3 * * *"`): `validate_live_quality` → `optimize_and_vacuum` (`OPTIMIZE` + `ZORDER` + `VACUUM RETAIN 168 HOURS`).

---

## D1–D4. Streamlit decision dashboard indicators (chunk 10)

The dashboard (`http://localhost:8501`, service `dashboard`) connects **only** to PostgreSQL (`elections_dw`) using the read-only `dashboard_ro` account (`default_transaction_read_only=on`, `statement_timeout=15000`, `TimeZone=UTC`) and displays a permanent **SIMULATED DATA** banner.

| Page | Queries (`dashboard/lib/queries.py`) | Key Business Rules (`dashboard/lib/indicators.py`) |
|---|---|---|
| **Election night (live)** (`views/live.py`) | `LIVE_LATEST`, `PREVIOUS_RESULT`, `LIVE_NATIONAL_TIMELINE`, `LIVE_STATE_TIMELINE` | States with data, votes counted (summed across states at latest snapshot, never across snapshots), reporting rate (`fmt_pct_reporting()` returns `"not available"` unless `expected_reliable = true`), national D−R margin, last event age (`fmt_age()`), electoral votes of states led |
| **Swing states and model** (`views/swing.py`) | `SWING_LATEST`, `FLIP_SCORES` | Pre-election `flip_probability` + `risk_band()` (`flip predicted` / `watch` / `low`) paired with `live_signal`; 2020 held-out test evaluation (real flips, caught, false alarms, missed) |
| **History 2000–2020** (`views/history.py`) | `HISTORY_YEARS`, `HISTORY_NATIONAL`, `HISTORY_STATES`, `STATES`, `COUNTY_HISTORY` | Real batch-layer MEDSL + Census ACS results (electoral votes, popular vote margin, flipped states per election, county margin vs median income) |
| **Data quality and freshness** (`views/quality.py`) | `FRESHNESS`, `DQ_LIVE_TOTALS`, `DQ_LIVE_BATCHES`, `DQ_RULE_FAILURES`, `DQ_BATCH_LATEST`, `GX_LATEST`, `RECON_SUMMARY`, `RECON_REASONS`, `RECON_GAPS` | Dataset freshness ages, live rejection & duplicate rates (`quality_rates()`), rule failure breakdown, GX suite status (`quarantine_negative_control` expected failure), Lambda reconciliation summary (`0` unexplained gaps) |

- **Empty/unreachable state**: `safe_query()` catches `DataUnavailable` and renders `"Waiting for data: ..."` with an actionable hint instead of a traceback (verified headlessly by `dashboard/tests/test_pages_without_db.py`).
- **Continuous live serving (`publish-live`)**: `jobs/publish_dw.py --scope live --watch 20` coordinates with Airflow via PostgreSQL session advisory lock (`pg_try_advisory_lock(7200909)`) so simulated runs reach the dashboard within ~1 minute.

---

## O1–O6. Observability & Prometheus metrics catalogue (chunk 11)

Every scrape target in `prometheus/prometheus.yml` maps to a real Docker Compose service (`15 s` scrape interval, `15 d` retention). Grafana (`http://localhost:3000`) provisions the `Prometheus` data source (`uid: prometheus`, `http://prometheus:9090`) and the 24-panel `US Elections Lakehouse — overview` dashboard (`grafana/dashboards/lakehouse-overview.json`) from Git.

| Exporter / Source | Scrape Job | Key Metrics Exposed |
|---|---|---|
| `lakehouse-exporter` (`exporter/lakehouse_exporter.py`, read-only `dashboard_ro` role) | `lakehouse` | `lakehouse_warehouse_up`, `lakehouse_dataset_age_seconds{dataset}`, `lakehouse_dataset_rows{dataset}`, `lakehouse_live_events_window{outcome}`, `lakehouse_dq_rows{dataset,outcome}`, `lakehouse_gx_outcome_ok{suite}`, `lakehouse_reconciliation_unexplained_counties{run_id}`, `lakehouse_current_run_info`, `lakehouse_live_votes_counted`, `lakehouse_model_scores` |
| `kafka-exporter` (`v1.7.0`) | `kafka` | `kafka_topic_partition_current_offset{topic}` → message throughput (`rate(...[2m])`) and DLQ count |
| `statsd-exporter` (`v0.26.1` + `statsd/mapping.yml`) | `airflow` | `airflow_dagrun_duration_seconds`, `airflow_task_finished_total{dag_id,task_id,state}`, `airflow_pool_open_slots{pool="spark"}`, `airflow_scheduler_heartbeat_total`, `airflow_dag_import_errors` |
| MinIO built-in (`/minio/v2/metrics/cluster`) | `minio` | `minio_bucket_usage_total_bytes{bucket}` |
| Spark `PrometheusServlet` (`spark/lakehouse/session.py`, `/metrics/prometheus`) | `spark-streaming`, `spark-on-demand` | `metrics_<app>_driver_spark_streaming_<query>_inputRate_total_Value`, `..._processingRate_total_Value`, JVM driver metrics |
| NiFi (`PrometheusReportingTask`, `:9092`) / `cAdvisor` (`v0.49.1`, opt-in `monitoring-system`) | `nifi`, `cadvisor` | Optional flowfile throughput & container CPU/memory (`container_cpu_usage_seconds_total`, `container_memory_working_set_bytes`) |

- **Alert rules (`prometheus/rules/lakehouse.yml`, unit-tested by `prometheus/tests/lakehouse_rules_test.yml`)**: `MonitoringTargetDown`, `StreamingJobDown`, `WarehouseUnreachable`, `ServingLagsBehindSilver` (`> 900 s`), `ReconciliationUnexplained` (`> 0`), `GreatExpectationsSuiteProblem`, `LiveQuarantineRateHigh` (`> 5 %` with `>= 100` events), `AirflowDagRunFailed`.

---

## S0. Synthetic fallback (only if a real source is unavailable)

`bash scripts/lake.sh data-synthetic` writes MEDSL-like and ACS-like files to **`data/synthetic/`**, a separate folder that NiFi never reads. Every row carries `_source = synthetic`. The files deliberately reproduce the real problems (FIPS without the leading zero, 2020 vote modes with and without TOTAL, rows with no FIPS, one annotation code) so that the rules can be tested. If they're ever used, the report must say so.
