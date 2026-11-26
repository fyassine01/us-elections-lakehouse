-- =====================================================================
-- gold/county_live_final : final (latest valid) state of every county of a run
-- Parameter  : :run_id
-- Input view : silver_live_current (one row per run x election x county,
--              MERGEd by Silver only when update_seq is higher)
-- This is the "speed layer" side of the Lambda reconciliation.
-- =====================================================================
SELECT run_id, election_year, state_po, county_fips, county_name,
       update_seq             AS final_update_seq,
       votes_dem              AS dem_votes,
       votes_rep              AS rep_votes,
       votes_other            AS other_votes,
       total_votes_counted    AS total_counted,
       expected_total_votes,
       expected_reliable,
       pct_reporting,
       event_ts_parsed        AS last_event_ts,
       _silver_ts             AS silver_updated_ts
FROM silver_live_current
WHERE run_id = :run_id;
