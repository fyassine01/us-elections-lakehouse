"""Every SQL statement of the dashboard, in one place.

Rules (checked by tests/test_queries.py):
  * read-only: each statement starts with SELECT or WITH;
  * values are passed as bind parameters (:run_id, :year, ...), never
    formatted into the text, so there is no SQL injection path;
  * only schema dw, i.e. what the read-only role may read.
The connection is also opened with default_transaction_read_only=on.
"""

# ------------------------------------------------------------------ runs
RUNS = """
SELECT run_id, election_year, first_snapshot_ts, last_snapshot_ts, states, is_simulated, published_at
FROM dw.live_run
ORDER BY published_at DESC
LIMIT 50
"""

# ------------------------------------------------------------------ live
# Latest snapshot per state of one run (each row = latest cumulative value per county, summed).
LIVE_LATEST = """
SELECT DISTINCT ON (f.state_po)
       f.state_po, s.state_name, s.census_region, s.electoral_votes,
       f.snapshot_ts, f.dem_votes, f.rep_votes, f.other_votes, f.total_counted,
       f.expected_total, f.expected_reliable, f.pct_reporting,
       f.counties_reporting, f.counties_expected, f.counties_reporting_pct,
       f.margin_pct, f.leader, f.last_event_ts, f.is_final_snapshot, f.is_simulated
FROM dw.fact_state_live f
JOIN dw.dim_state s ON s.state_po = f.state_po
WHERE f.run_id = :run_id
ORDER BY f.state_po, f.snapshot_ts DESC
"""

# National progression: Gold gives EVERY state of the run at EVERY snapshot of the
# event-time grid, so summing states per snapshot is correct (never across snapshots).
LIVE_NATIONAL_TIMELINE = """
SELECT snapshot_ts,
       SUM(dem_votes)     AS dem_votes,
       SUM(rep_votes)     AS rep_votes,
       SUM(total_counted) AS total_counted,
       COUNT(*) FILTER (WHERE total_counted > 0) AS states_with_data
FROM dw.fact_state_live
WHERE run_id = :run_id
GROUP BY snapshot_ts
ORDER BY snapshot_ts
"""

LIVE_STATE_TIMELINE = """
SELECT snapshot_ts, dem_votes, rep_votes, other_votes, total_counted, margin_pct,
       pct_reporting, expected_reliable, counties_reporting, counties_expected
FROM dw.fact_state_live
WHERE run_id = :run_id AND state_po = :state_po
ORDER BY snapshot_ts
"""

PREVIOUS_RESULT = """
SELECT state_po, winner_party AS prev_winner_party, margin_pct AS prev_margin_pct
FROM dw.fact_state_history
WHERE election_year = :year
"""

# ------------------------------------------------------------------ swing states / model
SWING_LATEST = """
SELECT DISTINCT ON (p.state_po)
       p.state_po, s.state_name, s.electoral_votes, p.snapshot_ts,
       p.flip_probability, p.predicted_flip, p.prev_winner_party, p.live_leader,
       p.live_margin_pct, p.counties_reporting_pct, p.live_signal,
       p.model_name, p.model_version, p.mlflow_run_id, p.threshold, p.scored_at, p.is_experimental
FROM dw.fact_swing_prediction p
JOIN dw.dim_state s ON s.state_po = p.state_po
WHERE p.run_id = :run_id
ORDER BY p.state_po, p.snapshot_ts DESC
"""

FLIP_SCORES = """
SELECT f.election_year, f.state_po, s.state_name, s.electoral_votes,
       f.flip_probability, f.predicted_flip, f.actual_flipped, f.split,
       f.model_name, f.model_version, f.mlflow_run_id
FROM dw.fact_flip_score f
JOIN dw.dim_state s ON s.state_po = f.state_po
ORDER BY f.election_year, f.flip_probability DESC
"""

# ------------------------------------------------------------------ history (batch layer)
HISTORY_YEARS = """
SELECT DISTINCT election_year FROM dw.fact_state_history ORDER BY election_year
"""

HISTORY_STATES = """
SELECT h.state_po, s.state_name, s.census_region, s.electoral_votes,
       h.dem_votes, h.rep_votes, h.other_votes, h.total_votes, h.margin_pct, h.winner_party,
       p.winner_party AS prev_winner_party
FROM dw.fact_state_history h
JOIN dw.dim_state s ON s.state_po = h.state_po
LEFT JOIN dw.fact_state_history p
       ON p.state_po = h.state_po AND p.election_year = h.election_year - 4
WHERE h.election_year = :year
ORDER BY s.electoral_votes DESC, h.state_po
"""

# Electoral votes use the 2012-2020 apportionment of dim_state, winner-take-all
# (Maine and Nebraska split their votes in reality): an approximation, labelled as such.
HISTORY_NATIONAL = """
SELECT h.election_year,
       SUM(h.dem_votes)   AS dem_votes,
       SUM(h.rep_votes)   AS rep_votes,
       SUM(h.other_votes) AS other_votes,
       SUM(h.total_votes) AS total_votes,
       SUM(s.electoral_votes) FILTER (WHERE h.winner_party = 'DEMOCRAT')   AS dem_ev,
       SUM(s.electoral_votes) FILTER (WHERE h.winner_party = 'REPUBLICAN') AS rep_ev
FROM dw.fact_state_history h
JOIN dw.dim_state s ON s.state_po = h.state_po
GROUP BY h.election_year
ORDER BY h.election_year
"""

COUNTY_HISTORY = """
SELECT c.county_fips, d.county_name, c.total_votes, c.dem_votes, c.rep_votes,
       c.margin_pct, c.winner_party, d.population, d.median_income, d.bachelor_rate, d.acs_year
FROM dw.fact_county_history c
LEFT JOIN dw.dim_county d ON d.county_fips = c.county_fips
WHERE c.state_po = :state_po AND c.election_year = :year
ORDER BY c.total_votes DESC
"""

STATES = """
SELECT state_po, state_name FROM dw.dim_state ORDER BY state_name
"""

# ------------------------------------------------------------------ quality
# Speed layer (silver_live): one dq_metrics row per micro-batch since :since.
DQ_LIVE_TOTALS = """
SELECT COUNT(*)                     AS micro_batches,
       COALESCE(SUM(rows_in), 0)            AS rows_in,
       COALESCE(SUM(rows_valid), 0)         AS rows_valid,
       COALESCE(SUM(rows_quarantined), 0)   AS rows_quarantined,
       COALESCE(SUM(duplicates_removed), 0) AS duplicates_removed,
       MAX(run_ts)                          AS last_batch_ts
FROM dw.dq_metrics
WHERE dataset = 'live_events' AND run_ts >= :since
"""

DQ_LIVE_BATCHES = """
SELECT run_ts, rows_in, rows_valid, rows_quarantined, duplicates_removed
FROM dw.dq_metrics
WHERE dataset = 'live_events' AND run_ts >= :since
ORDER BY run_ts
"""

DQ_RULE_FAILURES = """
SELECT r.key AS rule, SUM(r.value::bigint) AS failures
FROM dw.dq_metrics m
CROSS JOIN LATERAL jsonb_each_text(COALESCE(m.rule_failures, '{}'::jsonb)) AS r
WHERE m.dataset = :dataset AND m.run_ts >= :since
GROUP BY r.key
ORDER BY failures DESC
"""

DQ_BATCH_LATEST = """
SELECT DISTINCT ON (dataset)
       dataset, layer, run_id, run_ts, rows_in, rows_valid, rows_quarantined, duplicates_removed
FROM dw.dq_metrics
WHERE dataset <> 'live_events'
ORDER BY dataset, run_ts DESC
"""

GX_LATEST = """
SELECT suite, dataset, run_ts, rows_validated, evaluated, successful, success_percent,
       success, expected_success, outcome_ok
FROM dw.v_gx_latest
ORDER BY suite
"""

RECON_SUMMARY = """
SELECT run_id, counties, counties_match, counties_unexplained, states_match, states, computed_at
FROM dw.v_reconciliation_summary
WHERE run_id = :run_id
"""

RECON_REASONS = """
SELECT grain, status, reason, COUNT(*) AS entities, COALESCE(SUM(abs_diff), 0) AS abs_diff_votes
FROM dw.fact_reconciliation
WHERE run_id = :run_id
GROUP BY grain, status, reason
ORDER BY grain DESC, entities DESC
"""

RECON_GAPS = """
SELECT grain, entity_key, state_po, batch_total, live_total, abs_diff, rel_diff_pct, status, reason
FROM dw.fact_reconciliation
WHERE run_id = :run_id AND status <> 'MATCH'
ORDER BY (reason = 'unexplained') DESC, abs_diff DESC NULLS LAST
LIMIT 300
"""

FRESHNESS = """
SELECT dataset, last_success_ts, last_event_ts, row_count,
       EXTRACT(EPOCH FROM (now() - last_success_ts))::bigint AS age_seconds
FROM dw.pipeline_freshness
ORDER BY dataset
"""

ALL = {name: value for name, value in globals().items() if name.isupper() and isinstance(value, str)}
