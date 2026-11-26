-- =====================================================================
-- gold/county_history : one row per county unit and election
-- Input views : silver_history_county, ref_state
-- Same business definitions as state_history (margin, winner, swing), so a
-- county and its state can be compared column by column.
-- =====================================================================
WITH base AS (
  SELECT h.election_year, h.county_fips, h.state_po, h.county_name,
         h.unit_type, h.is_county_equivalent, h.mode_used,
         h.dem_votes, h.rep_votes, h.other_votes, h.total_votes,
         h.medsl_totalvotes,
         r.census_region,
         ROUND((h.dem_votes - h.rep_votes) / NULLIF(h.total_votes, 0) * 100, 4) AS margin_pct,
         CASE WHEN h.dem_votes > h.rep_votes THEN 'DEMOCRAT'
              WHEN h.rep_votes > h.dem_votes THEN 'REPUBLICAN'
              ELSE 'TIE' END                                                    AS winner_party
  FROM silver_history_county h
  JOIN ref_state r ON r.state_po = h.state_po
)
SELECT base.*,
       ROUND(total_votes / SUM(total_votes) OVER (PARTITION BY election_year, state_po) * 100, 4)
                                                                                AS share_of_state_votes_pct,
       LAG(margin_pct) OVER (PARTITION BY county_fips ORDER BY election_year)  AS prev_margin_pct,
       ROUND(margin_pct - LAG(margin_pct) OVER (PARTITION BY county_fips ORDER BY election_year), 4)
                                                                                AS swing_pts,
       winner_party <> LAG(winner_party) OVER (PARTITION BY county_fips ORDER BY election_year)
                                                                                AS flipped
FROM base;
