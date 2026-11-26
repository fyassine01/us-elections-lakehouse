-- States that changed party, or were won by less than 3 points, per election.
SELECT election_year, state_po, state_name, winner_party, prev_winner_party,
       margin_pct, prev_margin_pct, swing_pts, flipped
FROM gold_state_history
WHERE flipped OR ABS(margin_pct) < 3
ORDER BY election_year DESC, ABS(margin_pct);
