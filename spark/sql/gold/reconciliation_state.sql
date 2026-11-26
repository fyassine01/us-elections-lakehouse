-- =====================================================================
-- gold/reconciliation_state : Lambda reconciliation, state grain (test T11)
-- Parameter   : :run_id
-- Input views : gold_reconciliation_county (just computed), gold_state_history
--
-- The live stream is COUNTY level: it never contains the non-county units
-- (statewide write-ins, overseas ballots...). So the like-for-like comparison
-- is   batch_total (sum of batch counties)  vs  live_total (sum of live counties)
-- and the gap to the OFFICIAL state total is shown separately
-- (votes_outside_counties): it is expected, documented, and not an error.
-- =====================================================================
WITH c AS (
  SELECT * FROM gold_reconciliation_county WHERE run_id = :run_id
),
s AS (
  SELECT run_id, election_year, state_po,
         SUM(batch_dem) AS batch_dem, SUM(batch_rep) AS batch_rep,
         SUM(batch_other) AS batch_other, SUM(batch_total) AS batch_total,
         SUM(live_dem) AS live_dem, SUM(live_rep) AS live_rep,
         SUM(live_other) AS live_other, SUM(live_total) AS live_total,
         COUNT(*)                                                       AS counties_compared,
         SUM(CASE WHEN status = 'MATCH'         THEN 1 ELSE 0 END)      AS counties_match,
         SUM(CASE WHEN status = 'MISMATCH'      THEN 1 ELSE 0 END)      AS counties_mismatch,
         SUM(CASE WHEN status = 'MISSING_LIVE'  THEN 1 ELSE 0 END)      AS counties_missing_live,
         SUM(CASE WHEN status = 'MISSING_BATCH' THEN 1 ELSE 0 END)      AS counties_missing_batch,
         SUM(CASE WHEN status = 'MATCH' OR reason = 'zero_vote_county_not_simulated'
                  THEN 1 ELSE 0 END)                                    AS counties_ok,
         SUM(CASE WHEN in_live THEN 1 ELSE 0 END)                       AS counties_live,
         SUM(CASE WHEN in_batch THEN 1 ELSE 0 END)                      AS counties_batch,
         concat_ws(',', array_sort(collect_set(CASE WHEN status <> 'MATCH' THEN reason END)))
                                                                        AS gap_reasons
  FROM c
  GROUP BY run_id, election_year, state_po
)
SELECT s.run_id, s.election_year,
       'state' AS grain,
       s.state_po AS entity_key,
       s.state_po,
       s.batch_dem, s.batch_rep, s.batch_other, s.batch_total,
       s.live_dem, s.live_rep, s.live_other, s.live_total,
       ABS(COALESCE(s.batch_total, 0) - COALESCE(s.live_total, 0))      AS abs_diff,
       ABS(COALESCE(s.batch_dem, 0)   - COALESCE(s.live_dem, 0))
         + ABS(COALESCE(s.batch_rep, 0)   - COALESCE(s.live_rep, 0))
         + ABS(COALESCE(s.batch_other, 0) - COALESCE(s.live_other, 0))  AS abs_diff_by_party,
       ROUND(ABS(COALESCE(s.batch_total, 0) - COALESCE(s.live_total, 0))
             / NULLIF(s.batch_total, 0) * 100, 4)                       AS rel_diff_pct,
       CASE WHEN s.counties_ok = s.counties_compared THEN 'MATCH'
            WHEN s.counties_live = 0                 THEN 'MISSING_LIVE'
            WHEN s.counties_batch = 0                THEN 'MISSING_BATCH'
            ELSE 'MISMATCH' END                                         AS status,
       CASE WHEN s.gap_reasons = '' THEN 'exact' ELSE s.gap_reasons END AS reason,
       s.counties_compared, s.counties_match, s.counties_mismatch,
       s.counties_missing_live, s.counties_missing_batch,
       -- official state total = counties + non-county units (batch only)
       h.total_votes                                                    AS batch_official_total,
       h.votes_outside_counties                                         AS batch_votes_outside_counties,
       ROUND(h.votes_outside_counties / NULLIF(h.total_votes, 0) * 100, 4) AS outside_counties_pct,
       h.winner_party                                                   AS batch_winner,
       CASE WHEN s.live_dem > s.live_rep THEN 'DEMOCRAT'
            WHEN s.live_rep > s.live_dem THEN 'REPUBLICAN'
            WHEN s.live_total > 0        THEN 'TIE' END                 AS live_leader
FROM s
LEFT JOIN gold_state_history h
  ON h.election_year = s.election_year AND h.state_po = s.state_po;
