-- =====================================================================
-- gold/election_cube : the analytical cube, pre-aggregated with Spark SQL
-- Input views : silver_history_county, silver_history_noncounty,
--               gold_county_features, ref_state
--
-- Dimensions : election_year (always)
--              x geography   ROLLUP(census_region, state_po)  state is inside region
--              x demography  CUBE(size_band, income_band)     every combination
-- Measures   : dem / rep / other / total votes, margin, number of units
-- A dimension shown as 'ALL' is aggregated away; cube_level says which
-- dimensions are detailed on the row (e.g. "year x region x income").
--
-- The cube is SERVED from Gold (Delta) and queried with Spark SQL; the
-- PostgreSQL warehouse only receives what the dashboard needs (chunk 9).
-- =====================================================================
WITH unit_rows AS (
  SELECT h.election_year, r.census_region, h.state_po,
         COALESCE(f.size_band,   'unknown') AS size_band,
         COALESCE(f.income_band, 'unknown') AS income_band,
         h.dem_votes, h.rep_votes, h.other_votes, h.total_votes
  FROM silver_history_county h
  JOIN ref_state r ON r.state_po = h.state_po
  LEFT JOIN gold_county_features f
    ON  h.is_county_equivalent                  -- Alaska districts are not Census boroughs
    AND f.county_fips = h.county_fips
    AND f.vintage = CASE WHEN h.election_year <= 2012 THEN 2012 ELSE h.election_year END
  UNION ALL
  SELECT n.election_year, r.census_region, n.state_po,
         'non-county unit', 'non-county unit',
         n.dem_votes, n.rep_votes, n.other_votes, n.total_votes
  FROM silver_history_noncounty n
  JOIN ref_state r ON r.state_po = n.state_po
),
agg AS (
  SELECT election_year,
         census_region, state_po, size_band, income_band,
         GROUPING(census_region) AS g_region,
         GROUPING(state_po)      AS g_state,
         GROUPING(size_band)     AS g_size,
         GROUPING(income_band)   AS g_income,
         SUM(dem_votes)   AS dem_votes,
         SUM(rep_votes)   AS rep_votes,
         SUM(other_votes) AS other_votes,
         SUM(total_votes) AS total_votes,
         COUNT(*)         AS units
  FROM unit_rows
  GROUP BY election_year, ROLLUP(census_region, state_po), CUBE(size_band, income_band)
)
SELECT election_year,
       CASE WHEN g_region = 1 THEN 'ALL' ELSE census_region END AS census_region,
       CASE WHEN g_state  = 1 THEN 'ALL' ELSE state_po      END AS state_po,
       CASE WHEN g_size   = 1 THEN 'ALL' ELSE size_band     END AS size_band,
       CASE WHEN g_income = 1 THEN 'ALL' ELSE income_band   END AS income_band,
       concat_ws(' x ', 'year',
                 IF(g_region = 0, 'region', NULL), IF(g_state  = 0, 'state',  NULL),
                 IF(g_size   = 0, 'size',   NULL), IF(g_income = 0, 'income', NULL)) AS cube_level,
       dem_votes, rep_votes, other_votes, total_votes, units,
       ROUND((dem_votes - rep_votes) / NULLIF(total_votes, 0) * 100, 4) AS margin_pct,
       ROUND(dem_votes / NULLIF(total_votes, 0) * 100, 4)               AS dem_share_pct
FROM agg;
