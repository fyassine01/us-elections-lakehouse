-- =====================================================================
-- gold/state_history : one row per state and election (test T10)
-- Input views : silver_history_county, silver_history_noncounty, ref_state
--
-- State total = county units + non-county units (statewide write-ins,
-- overseas ballots, city units such as Kansas City MO). Without the
-- non-county units the state totals would be slightly below the official ones.
-- margin_pct = (dem - rep) / total * 100   (> 0 : Democratic lead)
-- =====================================================================
WITH county AS (
  SELECT election_year, state_po,
         SUM(dem_votes)   AS dem_votes,
         SUM(rep_votes)   AS rep_votes,
         SUM(other_votes) AS other_votes,
         SUM(total_votes) AS total_votes,
         COUNT(*)         AS county_units
  FROM silver_history_county
  GROUP BY election_year, state_po
),
noncounty AS (
  SELECT election_year, state_po,
         SUM(dem_votes)   AS dem_votes,
         SUM(rep_votes)   AS rep_votes,
         SUM(other_votes) AS other_votes,
         SUM(total_votes) AS total_votes
  FROM silver_history_noncounty
  GROUP BY election_year, state_po
),
state AS (
  SELECT COALESCE(c.election_year, n.election_year)              AS election_year,
         COALESCE(c.state_po, n.state_po)                        AS state_po,
         COALESCE(c.dem_votes, 0)   + COALESCE(n.dem_votes, 0)   AS dem_votes,
         COALESCE(c.rep_votes, 0)   + COALESCE(n.rep_votes, 0)   AS rep_votes,
         COALESCE(c.other_votes, 0) + COALESCE(n.other_votes, 0) AS other_votes,
         COALESCE(c.total_votes, 0) + COALESCE(n.total_votes, 0) AS total_votes,
         COALESCE(c.total_votes, 0)                              AS votes_in_counties,
         COALESCE(n.total_votes, 0)                              AS votes_outside_counties,
         COALESCE(c.county_units, 0)                             AS county_units
  FROM county c
  FULL OUTER JOIN noncounty n
    ON c.election_year = n.election_year AND c.state_po = n.state_po
),
measures AS (
  SELECT s.*,
         r.state_name, r.census_region,
         ROUND((s.dem_votes - s.rep_votes) / NULLIF(s.total_votes, 0) * 100, 4)             AS margin_pct,
         ROUND((s.dem_votes - s.rep_votes) / NULLIF(s.dem_votes + s.rep_votes, 0) * 100, 4) AS two_party_margin_pct,
         ROUND(s.dem_votes   / NULLIF(s.total_votes, 0) * 100, 4)                           AS dem_share_pct,
         ROUND(s.rep_votes   / NULLIF(s.total_votes, 0) * 100, 4)                           AS rep_share_pct,
         ROUND(s.other_votes / NULLIF(s.total_votes, 0) * 100, 4)                           AS other_share_pct,
         CASE WHEN s.dem_votes > s.rep_votes THEN 'DEMOCRAT'
              WHEN s.rep_votes > s.dem_votes THEN 'REPUBLICAN'
              ELSE 'TIE' END                                                                AS winner_party
  FROM state s
  JOIN ref_state r ON r.state_po = s.state_po
)
SELECT election_year, state_po, state_name, census_region,
       dem_votes, rep_votes, other_votes, total_votes,
       votes_in_counties, votes_outside_counties, county_units,
       margin_pct, two_party_margin_pct, dem_share_pct, rep_share_pct, other_share_pct,
       winner_party,
       -- change since the previous election of the same state (NULL for 2000)
       LAG(margin_pct)   OVER (PARTITION BY state_po ORDER BY election_year)                AS prev_margin_pct,
       ROUND(margin_pct - LAG(margin_pct) OVER (PARTITION BY state_po ORDER BY election_year), 4) AS swing_pts,
       LAG(winner_party) OVER (PARTITION BY state_po ORDER BY election_year)                AS prev_winner_party,
       winner_party <> LAG(winner_party) OVER (PARTITION BY state_po ORDER BY election_year) AS flipped
FROM measures;
