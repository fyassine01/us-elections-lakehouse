-- Delta Lake keeps every version of a Gold table (audit + time travel).
-- Read an old version with:
--   SELECT * FROM delta.`s3a://gold/state_history` VERSION AS OF 0
DESCRIBE HISTORY delta.`s3a://gold/state_history` LIMIT 10;
