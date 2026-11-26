-- National rollup by county size: the urban / rural divide over 20 years.
SELECT election_year, size_band, units, total_votes, dem_share_pct, margin_pct
FROM gold_election_cube
WHERE cube_level = 'year x size'
ORDER BY size_band, election_year;
