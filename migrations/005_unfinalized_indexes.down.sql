BEGIN;

DROP INDEX IF EXISTS idx_blocks_unfinalized;
DROP INDEX IF EXISTS idx_swap_events_unfinalized;

COMMIT;
