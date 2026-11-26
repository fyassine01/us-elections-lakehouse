-- =====================================================================
-- gold/ml_features : one row per state and election (target election Y)
-- Input views : gold_state_history, gold_county_features
--
-- Question (guide 10.1): will the state's winning party CHANGE compared
-- with the previous election?   label = flipped (1 = yes, 0 = no)
--
-- NO LEAKAGE (guide 10.2): every feature of row Y is computed from
-- elections BEFORE Y only (Y-4 and Y-8): never from the result of Y.
-- The result of Y appears only in `label`. A unit test changes the result
-- of Y and checks that the features of row Y do not move.
--
-- Demographics: the latest ACS vintage PUBLISHED before the election
-- (a 5-year vintage V is released in December of V+1):
--   Y = 2020 -> ACS 2016, Y = 2016 -> ACS 2012, Y <= 2012 -> ACS 2012 (the
--   earliest one pulled; published after those elections, flagged in
--   acs_published_before_election = FALSE). Demographics move slowly and
--   reveal nothing about the result, but the flag keeps it visible.
-- =====================================================================
WITH lagged AS (
  SELECT election_year, state_po, census_region, winner_party, flipped,
         LAG(margin_pct, 1)           OVER w AS prev_margin_pct,
         LAG(margin_pct, 2)           OVER w AS prev2_margin_pct,
         LAG(two_party_margin_pct, 1) OVER w AS prev_two_party_margin_pct,
         LAG(other_share_pct, 1)      OVER w AS prev_other_share_pct,
         LAG(winner_party, 1)         OVER w AS prev_winner_party,
         LAG(total_votes, 1)          OVER w AS prev_total_votes,
         LAG(total_votes, 2)          OVER w AS prev2_total_votes
  FROM gold_state_history
  WINDOW w AS (PARTITION BY state_po ORDER BY election_year)
),
acs AS (            -- county features aggregated to the state
  SELECT vintage, state_po,
         SUM(population)                                                      AS population,
         SUM(median_income * population)
           / NULLIF(SUM(CASE WHEN median_income IS NOT NULL THEN population END), 0)
                                                                              AS income_pw_mean,
         SUM(bachelor_plus) / NULLIF(SUM(pop_25plus), 0)                      AS bachelor_rate
  FROM gold_county_features
  GROUP BY vintage, state_po
),
features AS (
  SELECT l.*,
         CASE WHEN l.election_year >= 2020 THEN 2016
              WHEN l.election_year >= 2016 THEN 2012
              ELSE 2012 END                                                   AS acs_vintage
  FROM lagged l
)
SELECT f.election_year, f.state_po, f.census_region,
       CAST(f.flipped AS INT)                                                 AS label,
       f.winner_party                                                         AS actual_winner_party,
       f.prev_winner_party,
       -- ---- features (all from elections < Y) ----
       f.prev_margin_pct,
       f.prev2_margin_pct,
       ROUND(f.prev_margin_pct - f.prev2_margin_pct, 4)                       AS margin_trend,
       ABS(f.prev_margin_pct)                                                 AS abs_prev_margin,
       f.prev_two_party_margin_pct,
       f.prev_other_share_pct,
       ROUND(f.prev_total_votes / NULLIF(f.prev2_total_votes, 0) - 1, 6)      AS prev_turnout_growth,
       CASE WHEN f.prev_winner_party = 'DEMOCRAT' THEN 1.0 ELSE 0.0 END       AS prev_winner_dem,
       ROUND(LN(a.population), 6)                                             AS log_population,
       ROUND(a.income_pw_mean / 1000, 3)                                      AS income_k,
       ROUND(a.bachelor_rate, 6)                                              AS bachelor_rate,
       -- ---- lineage / guards ----
       f.acs_vintage,
       f.election_year >= 2016                                                AS acs_published_before_election,
       (f.prev_margin_pct IS NOT NULL AND f.prev2_margin_pct IS NOT NULL
        AND f.prev_total_votes IS NOT NULL AND f.prev2_total_votes IS NOT NULL
        AND a.population IS NOT NULL AND a.income_pw_mean IS NOT NULL
        AND a.bachelor_rate IS NOT NULL)                                      AS features_complete
FROM features f
LEFT JOIN acs a ON a.state_po = f.state_po AND a.vintage = f.acs_vintage;
