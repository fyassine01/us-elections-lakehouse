-- Reconciliation in one table: how many counties per status and reason.
SELECT status, reason, COUNT(*) AS counties,
       SUM(abs_diff) AS total_abs_diff
FROM gold_reconciliation_county
WHERE run_id = :run_id
GROUP BY status, reason
ORDER BY counties DESC;
