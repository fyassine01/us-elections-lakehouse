-- Latest snapshot of the simulated night (:run_id): electoral votes by leader.
-- SIMULATION, not an official result.
SELECT COALESCE(leader, 'NOT REPORTING') AS leader,
       COUNT(*)                          AS states,
       SUM(electoral_votes)              AS electoral_votes,
       SUM(total_counted)                AS votes_counted
FROM gold_state_live
WHERE run_id = :run_id AND is_final_snapshot
GROUP BY COALESCE(leader, 'NOT REPORTING')
ORDER BY electoral_votes DESC;
