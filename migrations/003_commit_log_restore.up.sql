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
-- apply or neither does. IF EXISTS keeps re-running it harmless.
--
-- Run it with ON_ERROR_STOP=1, or psql exits 0 even when the migration
-- rolled back:
--
--   psql -v ON_ERROR_STOP=1 -f migrations/003_commit_log_restore.up.sql
BEGIN;

ALTER TABLE commit_log DROP CONSTRAINT IF EXISTS commit_log_operation_check;

ALTER TABLE commit_log ADD CONSTRAINT commit_log_operation_check
  CHECK (operation IN ('append', 'rollback', 'restore', 'schema_change'));

-- Verify the postcondition instead of trusting the DROP.
--
-- The DROP names one auto-generated constraint. If the original was ever
-- renamed, or a second CHECK on this column exists, IF EXISTS quietly skips
-- it, the ADD succeeds, and the migration reports success while 'restore'
-- is still rejected by the constraint left behind — the exact shape that
-- makes an unmigrated-looking database out of a migrated-looking one.
--
-- So the check is the runtime behaviour itself, not the catalog: insert a
-- 'restore' row and remove it again. version_id is supplied explicitly so
-- the probe cannot consume a real version number, and the whole thing is
-- inside this transaction regardless.
DO $$
BEGIN
    INSERT INTO commit_log (version_id, table_name, operation, affected_row_count)
    VALUES (-1, 'migration_003_postcondition', 'restore', 0);
    DELETE FROM commit_log WHERE version_id = -1;
EXCEPTION WHEN check_violation THEN
    RAISE EXCEPTION
        'migration 003 did not take effect: commit_log still rejects operation=''restore''. '
        'Another CHECK constraint on that column is overriding it — list them with: '
        'SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint '
        'WHERE conrelid = ''commit_log''::regclass AND contype = ''c'';';
END $$;

COMMIT;
