-- Partial indexes over the rows still awaiting promotion. Without them every
-- store.PromoteConfidence pass rescans all of the finalized history; with them
-- it reads only the unfinalized tail, which stays small.
--
-- Re-runnable (IF NOT EXISTS), transactional and verified, as in 001-004.
-- CREATE INDEX blocks writes to the table while it builds; CONCURRENTLY is not
-- possible inside a transaction. Stop the indexer before applying this.
-- Each index has its own transaction so that only one table is ever locked:
-- the indexer locks these two in both orders (blocks first to append,
-- swap_events first to reorg), so holding both could deadlock and halt it.
--
--   psql -v ON_ERROR_STOP=1 -f migrations/005_unfinalized_indexes.up.sql
BEGIN;

CREATE INDEX IF NOT EXISTS idx_blocks_unfinalized
  ON blocks(block_number) WHERE confidence <> 'finalized';

COMMIT;
BEGIN;

CREATE INDEX IF NOT EXISTS idx_swap_events_unfinalized
  ON swap_events(block_number) WHERE confidence <> 'finalized';

-- IF NOT EXISTS matches on name alone, so check the shape, and that the index
-- is usable (valid) and not unique.
DO $$
DECLARE
    tbl TEXT;
BEGIN
    FOREACH tbl IN ARRAY ARRAY['blocks', 'swap_events'] LOOP
        IF NOT EXISTS (
            SELECT 1 FROM pg_indexes i
            JOIN pg_index x ON x.indexrelid = to_regclass('public.' || i.indexname)
            WHERE i.schemaname = 'public' AND i.tablename = tbl
              AND i.indexname = 'idx_' || tbl || '_unfinalized'
              AND i.indexdef LIKE '%(block_number) WHERE (confidence <> ''finalized''::text)'
              AND x.indisvalid AND NOT x.indisunique
        ) THEN
            RAISE EXCEPTION
                'migration 005 did not take effect: idx_%_unfinalized is missing or has a different definition', tbl;
        END IF;
    END LOOP;
END $$;

COMMIT;
