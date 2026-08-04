-- blocks: per-block confidence tier (unsafe/safe/finalized), used to decide
-- how far behind the chain head a block must be before the rows it
-- produced are trusted enough to serve.
--
-- CREATE TABLE IF NOT EXISTS / CREATE INDEX IF NOT EXISTS make this
-- re-runnable -- see migration 001's header comment for why this matters
-- (a previous setup loop applied every migration on every run and broke on
-- exactly this kind of statement the second time through) and why the
-- BEGIN/COMMIT wrapper still matters even though every statement here is
-- IF-NOT-EXISTS-guarded.
--
--   psql -v ON_ERROR_STOP=1 -f migrations/002_confidence_tier.up.sql
BEGIN;

CREATE TABLE IF NOT EXISTS blocks (
  block_number BIGINT PRIMARY KEY,
  block_hash   TEXT NOT NULL,
  parent_hash  TEXT NOT NULL,
  timestamp    TIMESTAMPTZ NOT NULL,
  confidence   TEXT NOT NULL DEFAULT 'unsafe'
                 CHECK (confidence IN ('unsafe','safe','finalized'))
);
CREATE INDEX IF NOT EXISTS idx_blocks_confidence ON blocks(confidence);

-- Verify the postcondition instead of trusting IF NOT EXISTS -- see
-- migration 001's identical check for the reasoning.
DO $$
BEGIN
    IF to_regclass('public.blocks') IS NULL THEN
        RAISE EXCEPTION 'migration 002 did not take effect: blocks is still missing';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'blocks'
          AND column_name = 'confidence'
    ) THEN
        RAISE EXCEPTION
            'migration 002 did not take effect: blocks exists but has no confidence column '
            '(a pre-existing table with a different shape is shadowing what this migration creates)';
    END IF;
END $$;

COMMIT;
