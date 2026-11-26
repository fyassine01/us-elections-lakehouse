-- The guide's example query (section 9), on the Silver county table.
-- Note: county units only. gold_state_history also adds the non-county units,
-- so its totals are the official ones (compare the two in the demo).
SELECT
  state_po,
  election_year AS year,
  SUM(dem_votes)   AS dem_votes,
  SUM(rep_votes)   AS rep_votes,
  SUM(other_votes) AS other_votes,
  SUM(total_votes) AS total_votes,
  ROUND((SUM(dem_votes) - SUM(rep_votes)) / SUM(total_votes), 4) AS margin
FROM silver_history_county
GROUP BY state_po, election_year
ORDER BY year DESC, state_po;
