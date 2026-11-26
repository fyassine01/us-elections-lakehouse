-- The guide's reconciliation example (section 9.1), on the Gold tables:
-- batch 2020 result vs final live result rebuilt from the events of :run_id.
SELECT
  county_fips,
  h.state_po,
  h.total_votes                         AS batch_total,
  l.total_counted                       AS live_total,
  ABS(h.total_votes - l.total_counted)  AS absolute_difference
FROM (SELECT * FROM gold_county_history WHERE election_year = 2020) h
JOIN (SELECT * FROM gold_county_live_final WHERE run_id = :run_id) l
  USING (county_fips)
ORDER BY absolute_difference DESC, county_fips
LIMIT 20;
