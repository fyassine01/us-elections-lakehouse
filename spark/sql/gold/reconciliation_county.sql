-- =====================================================================
-- gold/reconciliation_county : Lambda reconciliation, county grain (test T11)
-- Parameter   : :run_id
-- Input views : silver_history_county      BATCH layer (official MEDSL result)
--               gold_county_live_final     SPEED layer (rebuilt from events)
--               sim_truth                  what the simulator really sent
--                                          (truth.csv; empty if unavailable)
--
-- status (same values as dw.fact_reconciliation):
--   MATCH          both sides present, dem, rep AND other identical to the vote
--   MISMATCH       both present, at least one count differs
--   MISSING_LIVE   in the batch result, never received live
--   MISSING_BATCH  received live, unknown to the batch result
-- reason: WHY, so that every gap is explained (guide 9.1, point 4):
--   exact                              nothing to explain
--   zero_vote_county_not_simulated     batch total = 0, the simulator skips such units
--   live_not_received_yet              in truth.csv but no valid event yet (stream running)
--   live_not_final                     events received, but not the last update yet
--   batch_vs_simulator_rule_difference live = what was sent, batch differs (source rules)
--   not_in_simulation                  in batch, not sent by this run
--   not_in_batch_silver                live county absent from Silver history
--                                      (look in silver/_quarantine/medsl_history)
--   no_truth_file                      gap present, truth.csv missing: cannot classify
--   unexplained                        a real pipeline problem: investigate
-- =====================================================================
WITH live AS (
  SELECT * FROM gold_county_live_final WHERE run_id = :run_id
),
run_year AS (
  SELECT MAX(election_year) AS election_year FROM live
),
scope AS (        -- a run can be limited to some states (--states): compare those only
  SELECT state_po FROM live
  UNION
  SELECT state_po FROM sim_truth
),
batch AS (
  SELECT h.county_fips, h.state_po, h.county_name,
         h.dem_votes, h.rep_votes, h.other_votes, h.total_votes
  FROM silver_history_county h
  WHERE h.election_year = (SELECT election_year FROM run_year)
    AND h.state_po IN (SELECT state_po FROM scope)
),
has_truth AS (
  SELECT COUNT(*) > 0 AS ok FROM sim_truth
),
j AS (
  SELECT COALESCE(b.county_fips, l.county_fips) AS county_fips,
         COALESCE(b.state_po,    l.state_po)    AS state_po,
         COALESCE(b.county_name, l.county_name) AS county_name,
         b.dem_votes AS batch_dem, b.rep_votes AS batch_rep,
         b.other_votes AS batch_other, b.total_votes AS batch_total,
         l.dem_votes AS live_dem, l.rep_votes AS live_rep,
         l.other_votes AS live_other, l.total_counted AS live_total,
         l.final_update_seq AS live_update_seq,
         t.n_updates   AS truth_n_updates,
         t.truth_total AS truth_total,
         (t.truth_dem = l.dem_votes AND t.truth_rep = l.rep_votes AND t.truth_other = l.other_votes)
                       AS live_equals_truth,
         b.county_fips IS NOT NULL AS in_batch,
         l.county_fips IS NOT NULL AS in_live,
         t.county_fips IS NOT NULL AS in_truth
  FROM batch b
  FULL OUTER JOIN live l ON l.county_fips = b.county_fips
  LEFT JOIN sim_truth t  ON t.county_fips = COALESCE(b.county_fips, l.county_fips)
),
classified AS (
  SELECT j.*,
         CASE WHEN in_batch AND in_live
                   AND batch_dem = live_dem AND batch_rep = live_rep AND batch_other = live_other
                                    THEN 'MATCH'
              WHEN in_batch AND in_live THEN 'MISMATCH'
              WHEN in_batch         THEN 'MISSING_LIVE'
              ELSE                       'MISSING_BATCH' END AS status
  FROM j
)
SELECT :run_id AS run_id,
       (SELECT election_year FROM run_year) AS election_year,
       'county' AS grain,
       c.county_fips AS entity_key,
       c.county_fips, c.state_po, c.county_name,
       c.batch_dem, c.batch_rep, c.batch_other, c.batch_total,
       c.live_dem, c.live_rep, c.live_other, c.live_total,
       ABS(COALESCE(c.batch_total, 0) - COALESCE(c.live_total, 0))      AS abs_diff,
       ABS(COALESCE(c.batch_dem, 0)   - COALESCE(c.live_dem, 0))
         + ABS(COALESCE(c.batch_rep, 0)   - COALESCE(c.live_rep, 0))
         + ABS(COALESCE(c.batch_other, 0) - COALESCE(c.live_other, 0))  AS abs_diff_by_party,
       ROUND(ABS(COALESCE(c.batch_total, 0) - COALESCE(c.live_total, 0))
             / NULLIF(c.batch_total, 0) * 100, 4)                       AS rel_diff_pct,
       c.status,
       CASE WHEN c.status = 'MATCH'                                     THEN 'exact'
            WHEN c.status = 'MISSING_LIVE' AND c.batch_total = 0        THEN 'zero_vote_county_not_simulated'
            WHEN NOT (SELECT ok FROM has_truth)                         THEN 'no_truth_file'
            WHEN c.status = 'MISSING_LIVE' AND c.in_truth               THEN 'live_not_received_yet'
            WHEN c.status = 'MISSING_LIVE'                              THEN 'not_in_simulation'
            WHEN c.status = 'MISSING_BATCH'                             THEN 'not_in_batch_silver'
            WHEN c.in_truth AND c.live_update_seq < c.truth_n_updates   THEN 'live_not_final'
            WHEN c.in_truth AND c.live_equals_truth                     THEN 'batch_vs_simulator_rule_difference'
            ELSE 'unexplained' END                                      AS reason,
       c.live_update_seq, c.truth_n_updates, c.truth_total,
       c.in_batch, c.in_live, c.in_truth
FROM classified c;
