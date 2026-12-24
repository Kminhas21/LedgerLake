-- One transaction per index, for the same reason as the up migration: holding
-- locks on both tables could deadlock a running indexer.
BEGIN;
DROP INDEX IF EXISTS idx_blocks_unfinalized;
COMMIT;

BEGIN;
DROP INDEX IF EXISTS idx_swap_events_unfinalized;
COMMIT;
