-- commit_log gains a fourth operation: 'restore'.
--
-- A reorg orphans the abandoned fork's swap_events rows; if the chain later
-- returns to that fork, those exact rows (same block_hash, same log_index)
-- become canonical again. That is a real change to the ledger and needs a
-- version row, but it is not an append: the rows already existed, so
-- recording it as one makes anything replaying commit_log to reconstruct
-- appended-row counts count them twice.
--
-- With 'restore' the log replays correctly for every row, including rows
-- that were orphaned and later restored:
--   append   +n canonical rows that did not exist before
--   rollback -n
--   restore  +n rows that were already stored, put back to canonical
--
-- BEGIN/COMMIT matters here and is not decoration. psql autocommits each
-- statement, so an unwrapped DROP followed by a failing ADD would leave the
-- column with no CHECK at all — strictly worse than either version of the
-- constraint. Postgres does transactional DDL, so the pair either both
-- apply or neither does.
BEGIN;

ALTER TABLE commit_log DROP CONSTRAINT IF EXISTS commit_log_operation_check;

ALTER TABLE commit_log ADD CONSTRAINT commit_log_operation_check
  CHECK (operation IN ('append', 'rollback', 'restore', 'schema_change'));

COMMIT;
