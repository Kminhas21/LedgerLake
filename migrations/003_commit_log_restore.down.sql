-- Narrow commit_log.operation back to the original three values.
--
-- This fails if any 'restore' row has already been written, and that is
-- deliberate. commit_log rows are permanent and never modified, so there is
-- no honest way to roll this back once restores exist: deleting them would
-- erase writes that really happened, and relabelling them as 'append' would
-- make a replay double-count the rows they describe. If this fails with a
-- check-constraint violation, the data has moved past the point where the
-- schema can be narrowed; that is the answer, not something to force.
--
-- BEGIN/COMMIT is what makes that failure safe. psql autocommits each
-- statement, so unwrapped, the DROP would stick and only the ADD would
-- fail — leaving commit_log.operation with no CHECK at all, which is how a
-- refused rollback would silently become a *weaker* schema than the one it
-- was trying to restore.
BEGIN;

ALTER TABLE commit_log DROP CONSTRAINT IF EXISTS commit_log_operation_check;

ALTER TABLE commit_log ADD CONSTRAINT commit_log_operation_check
  CHECK (operation IN ('append', 'rollback', 'schema_change'));

COMMIT;
