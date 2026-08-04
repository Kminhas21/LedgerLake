-- swap_events: append-only raw event log
-- commit_log: ordered transaction log (LedgerLake's source of truth for versions)
--
-- CREATE TABLE IF NOT EXISTS / CREATE INDEX IF NOT EXISTS make this
-- re-runnable, the same idempotency migrations 003 and 004 already
-- established for themselves. Without it, a second run of this file (or of
-- scripts/migrate.sh, which applies every migrations/*.up.sql it finds,
-- every time it is invoked) would abort with "relation swap_events already
-- exists" -- which is exactly what happened once before this fix: a setup
-- loop that applied every migration on every run worked the first time and
-- broke the moment it was re-run, aborting on 001 before it ever reached a
-- later migration the operator actually needed.
--
-- BEGIN/COMMIT still matters even though every statement below is
-- IF-NOT-EXISTS-guarded: psql autocommits each statement individually, so
-- without the wrapper a run that fails partway through (e.g. an index
-- statement, after the table above it already committed) would leave the
-- schema in a state that is neither this migration's start nor its end --
-- exactly the half-applied shape idempotency is supposed to rule out.
--
-- Run it with ON_ERROR_STOP=1, or psql exits 0 even when the migration
-- rolled back:
--
--   psql -v ON_ERROR_STOP=1 -f migrations/001_init.up.sql
BEGIN;

CREATE TABLE IF NOT EXISTS swap_events (
  id              BIGSERIAL PRIMARY KEY,
  block_number    BIGINT       NOT NULL,
  block_hash      TEXT         NOT NULL,
  parent_hash     TEXT         NOT NULL,
  log_index       INT          NOT NULL,
  tx_hash         TEXT         NOT NULL,
  pool_address    TEXT         NOT NULL,
  sender          TEXT         NOT NULL,
  amount0         NUMERIC      NOT NULL,
  amount1         NUMERIC      NOT NULL,
  sqrt_price_x96  NUMERIC      NOT NULL,
  tick            INT          NOT NULL,
  liquidity       NUMERIC      NOT NULL,
  block_timestamp TIMESTAMPTZ  NOT NULL,
  ingested_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
  confidence      TEXT         NOT NULL DEFAULT 'unsafe'
                    CHECK (confidence IN ('unsafe','safe','finalized')),
  status          TEXT         NOT NULL DEFAULT 'canonical'
                    CHECK (status IN ('canonical','orphaned')),
  UNIQUE (block_hash, log_index)
);
CREATE INDEX IF NOT EXISTS idx_swap_events_block ON swap_events(block_number);
CREATE INDEX IF NOT EXISTS idx_swap_events_pool_block ON swap_events(pool_address, block_number);
CREATE INDEX IF NOT EXISTS idx_swap_events_status ON swap_events(status) WHERE status = 'canonical';

-- commit_log: ordered transaction log (LedgerLake's source of truth for versions)
CREATE TABLE IF NOT EXISTS commit_log (
  version_id          BIGSERIAL PRIMARY KEY,
  table_name          TEXT        NOT NULL,
  operation           TEXT        NOT NULL
                        CHECK (operation IN ('append','rollback','schema_change')),
  block_range_start   BIGINT,
  block_range_end     BIGINT,
  affected_row_count  INT         NOT NULL DEFAULT 0,
  parent_version_id   BIGINT REFERENCES commit_log(version_id),
  created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_commit_log_table_version ON commit_log(table_name, version_id);

-- Verify the postcondition instead of trusting IF NOT EXISTS: if either
-- table already existed with a different shape (e.g. a hand-created table,
-- or a table left behind by an earlier, abandoned draft of this migration),
-- CREATE TABLE IF NOT EXISTS silently does nothing and this migration would
-- report success over a table this build cannot actually use. Mirrors
-- migrations 003 and 004's own postcondition checks, and
-- store.tablesExist's probe.
DO $$
BEGIN
    IF to_regclass('public.swap_events') IS NULL THEN
        RAISE EXCEPTION 'migration 001 did not take effect: swap_events is still missing';
    END IF;
    IF to_regclass('public.commit_log') IS NULL THEN
        RAISE EXCEPTION 'migration 001 did not take effect: commit_log is still missing';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'swap_events'
          AND column_name = 'confidence'
    ) THEN
        RAISE EXCEPTION
            'migration 001 did not take effect: swap_events exists but has no confidence column '
            '(a pre-existing table with a different shape is shadowing what this migration creates)';
    END IF;
END $$;

COMMIT;
