-- A slice of the cube: margin by region and county income band, 2016 vs 2020.
SELECT election_year, census_region, income_band, units, total_votes, margin_pct
FROM gold_election_cube
WHERE cube_level = 'year x region x income'
  AND election_year IN (2016, 2020)
ORDER BY census_region, income_band, election_year;
