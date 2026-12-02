-- =====================================================================
-- gold/state_live : one row per state and per snapshot of ONE simulation run
-- Parameters  : :run_id, :snapshot_seconds
-- Input views : silver_live_events (distinct valid events, chunk 5),
--               silver_history_county (batch: counties expected per state),
--               ref_state
--
-- ANTI DOUBLE-COUNTING RULE (guide 9.1)
--   Events carry CUMULATIVE counts. For every snapshot time t and every
--   county we keep ONE event: the latest one known at t (event_ts <= t,
--   highest update_seq). Only then are the COUNTIES summed into a state.
--   Two snapshots of the same county are never added together.
--
-- Snapshots are a regular event-time grid (every :snapshot_seconds), so the
-- table is reproducible: recomputing it after late events arrive gives the
-- corrected history (the Lambda batch view of the speed layer).
-- =====================================================================
WITH ev AS (
  SELECT election_year, state_po, county_fips, update_seq, event_ts_parsed,
         votes_dem, votes_rep, votes_other, total_votes_counted,
         expected_total_votes, expected_reliable
  FROM silver_live_events
  WHERE run_id = :run_id
),
bounds AS (
  SELECT election_year,
         timestamp_seconds(FLOOR(unix_timestamp(MIN(event_ts_parsed)) / :snapshot_seconds) * :snapshot_seconds) AS t0,
         -- unix_millis, not unix_timestamp: unix_timestamp() truncates to the second, so a last
         -- event at hh:mm:30.469 gave a grid ending at hh:mm:30.000 and was left out of the
         -- final snapshot (found on run video-20261129T163117: NV short by one county update)
         timestamp_seconds(CEIL(unix_millis(MAX(event_ts_parsed)) / (1000.0 * :snapshot_seconds))
                           * :snapshot_seconds) AS t1
  FROM ev
  GROUP BY election_year
),
grid AS (
  SELECT election_year,
         explode(sequence(t0, t1, make_dt_interval(0, 0, 0, :snapshot_seconds))) AS snapshot_ts
  FROM bounds
),
run_states AS (
  SELECT DISTINCT election_year, state_po FROM ev
),
universe AS (     -- counties that SHOULD report, known from the batch layer
  SELECT h.election_year, h.state_po, COUNT(*) AS counties_expected
  FROM silver_history_county h
  JOIN run_states s ON s.election_year = h.election_year AND s.state_po = h.state_po
  WHERE h.total_votes > 0
  GROUP BY h.election_year, h.state_po
),
asof AS (         -- every event known at each snapshot, ranked per county
  SELECT g.snapshot_ts, e.*,
         ROW_NUMBER() OVER (PARTITION BY g.snapshot_ts, e.county_fips
                            ORDER BY e.update_seq DESC, e.event_ts_parsed DESC) AS rn
  FROM grid g
  JOIN ev e
    ON e.election_year = g.election_year
   AND e.event_ts_parsed <= g.snapshot_ts
),
state_snap AS (   -- latest snapshot of each county, THEN summed per state
  SELECT snapshot_ts, election_year, state_po,
         SUM(votes_dem)           AS dem_votes,
         SUM(votes_rep)           AS rep_votes,
         SUM(votes_other)         AS other_votes,
         SUM(total_votes_counted) AS total_counted,
         COUNT(*)                 AS counties_reporting,
         SUM(CASE WHEN expected_reliable AND expected_total_votes IS NOT NULL THEN 1 ELSE 0 END)
                                  AS counties_with_reliable_expected,
         SUM(CASE WHEN expected_reliable THEN expected_total_votes END)
                                  AS expected_total_of_reliable_counties,
         MAX(event_ts_parsed)     AS last_event_ts
  FROM asof
  WHERE rn = 1
  GROUP BY snapshot_ts, election_year, state_po
),
filled AS (       -- every state of the run at every snapshot, 0 before its first report
  SELECT g.snapshot_ts, g.election_year, rs.state_po,
         COALESCE(s.dem_votes, 0)          AS dem_votes,
         COALESCE(s.rep_votes, 0)          AS rep_votes,
         COALESCE(s.other_votes, 0)        AS other_votes,
         COALESCE(s.total_counted, 0)      AS total_counted,
         COALESCE(s.counties_reporting, 0) AS counties_reporting,
         COALESCE(s.counties_with_reliable_expected, 0) AS counties_with_reliable_expected,
         s.expected_total_of_reliable_counties,
         s.last_event_ts,
         u.counties_expected
  FROM grid g
  JOIN run_states rs ON rs.election_year = g.election_year
  LEFT JOIN state_snap s
    ON s.snapshot_ts = g.snapshot_ts AND s.state_po = rs.state_po
  LEFT JOIN universe u
    ON u.election_year = g.election_year AND u.state_po = rs.state_po
),
flagged AS (
  -- The expected STATE total is reliable only when EVERY expected county has
  -- reported with a reliable estimate. Otherwise pct_reporting = NULL
  -- ("not available"), exactly like the county rule of the proposal.
  SELECT f.*,
         COALESCE(f.counties_reporting = f.counties_expected
                  AND f.counties_with_reliable_expected = f.counties_expected, FALSE) AS expected_reliable
  FROM filled f
)
SELECT :run_id AS run_id,
       f.election_year, f.snapshot_ts, f.state_po, r.state_name, r.electoral_votes,
       f.dem_votes, f.rep_votes, f.other_votes, f.total_counted,
       CASE WHEN f.expected_reliable THEN f.expected_total_of_reliable_counties END AS expected_total,
       f.expected_reliable,
       CASE WHEN f.expected_reliable
            THEN ROUND(f.total_counted / NULLIF(f.expected_total_of_reliable_counties, 0) * 100, 2)
       END                                                                          AS pct_reporting,
       f.counties_reporting, f.counties_expected,
       ROUND(f.counties_reporting / NULLIF(f.counties_expected, 0) * 100, 2)        AS counties_reporting_pct,
       f.counties_with_reliable_expected,
       ROUND((f.dem_votes - f.rep_votes) / NULLIF(f.total_counted, 0) * 100, 4)     AS margin_pct,
       CASE WHEN f.total_counted = 0        THEN NULL
            WHEN f.dem_votes > f.rep_votes  THEN 'DEMOCRAT'
            WHEN f.rep_votes > f.dem_votes  THEN 'REPUBLICAN'
            ELSE 'TIE' END                                                          AS leader,
       f.last_event_ts,
       f.snapshot_ts = MAX(f.snapshot_ts) OVER (PARTITION BY f.election_year)       AS is_final_snapshot,
       TRUE                                                                         AS is_simulated
FROM flagged f
JOIN ref_state r ON r.state_po = f.state_po;
