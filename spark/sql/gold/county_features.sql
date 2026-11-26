-- =====================================================================
-- gold/county_features : one row per county and ACS vintage (2012, 2016, 2020)
-- Input views : silver_census_county, ref_state
-- Socio-demographic variables + readable bands used by the cube and the
-- ML features (chunk 8). Incomes are NOMINAL dollars of each vintage.
-- =====================================================================
WITH c AS (
  SELECT vintage, county_fips, state_po, county_name,
         population, median_income, pop_25plus, bachelor_plus, bachelor_rate
  FROM silver_census_county
),
state_ref AS (      -- state medians, to express a county relative to its state
  SELECT vintage, state_po,
         SUM(population)                         AS state_population,
         percentile_approx(median_income, 0.5)   AS state_median_of_county_income,
         SUM(bachelor_plus) / NULLIF(SUM(pop_25plus), 0) AS state_bachelor_rate
  FROM c
  GROUP BY vintage, state_po
)
SELECT c.vintage, c.county_fips, c.state_po, c.county_name, r.census_region,
       c.population, c.median_income, c.pop_25plus, c.bachelor_plus, c.bachelor_rate,
       ROUND(c.population / NULLIF(s.state_population, 0), 6)                    AS pop_share_of_state,
       ROUND(c.median_income / NULLIF(s.state_median_of_county_income, 0), 4)    AS income_vs_state_median,
       ROUND(c.bachelor_rate - s.state_bachelor_rate, 6)                         AS bachelor_rate_vs_state,
       CASE WHEN c.population IS NULL     THEN 'unknown'
            WHEN c.population <    10000  THEN '1: <10k'
            WHEN c.population <    50000  THEN '2: 10k-50k'
            WHEN c.population <   250000  THEN '3: 50k-250k'
            WHEN c.population <  1000000  THEN '4: 250k-1M'
            ELSE '5: 1M+' END                                                    AS size_band,
       CASE WHEN c.median_income IS NULL  THEN 'unknown'
            WHEN c.median_income <  45000 THEN '1: <45k'
            WHEN c.median_income <  60000 THEN '2: 45k-60k'
            WHEN c.median_income <  75000 THEN '3: 60k-75k'
            ELSE '4: 75k+' END                                                   AS income_band,
       CASE WHEN c.bachelor_rate IS NULL  THEN 'unknown'
            WHEN c.bachelor_rate < 0.15   THEN '1: <15%'
            WHEN c.bachelor_rate < 0.25   THEN '2: 15-25%'
            WHEN c.bachelor_rate < 0.35   THEN '3: 25-35%'
            ELSE '4: 35%+' END                                                   AS education_band
FROM c
JOIN state_ref s ON s.vintage = c.vintage AND s.state_po = c.state_po
JOIN ref_state r ON r.state_po = c.state_po;
