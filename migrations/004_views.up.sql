-- materialized_views: the registry of view *definitions* -- which SQL/params
-- a named view ("rolling_volume", "price", "ohlc_1m", ...) currently means,
-- versioned, with a canary/promote/rollback rollout lifecycle. This table
-- records which definition is live; it does not hold computed output.
--
-- view_output: computed rows produced by evaluating one (view_name, version)
-- over a time window. Kept separate from materialized_views because the two
-- change at very different rates -- a definition is registered once and
-- rolled out over hours or days, output is written every bucket.
--
-- Task 10 only creates these two tables and the Go helpers that compute
-- values by reading swap_events directly (internal/views); nothing here
-- writes to view_output yet, and no refresh job exists. The
-- canary/promote/rollback *state machine* -- which transitions are legal,
-- whether rollout_pct may move down, whether 'rolled_back' can return to
-- 'live' -- was explicitly out of scope for this migration and for
-- internal/views at the time it was written; that state machine now lives
-- in internal/control (Task 12) -- see that package's doc comment.
--
-- materialized_views and view_output were not yet a dependency of any
-- shipped binary when this migration was written -- cmd/indexer never
-- touches them, and internal/views' own tests open the database directly
-- -- so store.VerifySchema did not gate startup on this migration at
-- first. That changed with cmd/api (Task 13): the /views,
-- .../promote and .../rollback endpoints depend on these tables at
-- request time, so store.VerifySchema now checks for them too (see the
-- entry for "004_views.up.sql" in internal/store/schema.go's
-- schemaRequirements) -- the same startup-time refusal 001-003 already
-- get, rather than a confusing mid-request "relation does not exist"
-- the first time someone calls a /views endpoint against an unmigrated
-- database.
--
-- CREATE TABLE IF NOT EXISTS / CREATE INDEX IF NOT EXISTS make this
-- re-runnable, the same idempotency 003 established for its ALTERs.
-- BEGIN/COMMIT still matters: psql autocommits each statement individually,
-- so without the wrapper a table create that fails partway (e.g. the index
-- statement, if the table create above it already committed) would leave
-- one table present and the other missing instead of both-or-neither.
--
-- Run it with ON_ERROR_STOP=1, or psql exits 0 even when the migration
-- rolled back:
--
--   psql -v ON_ERROR_STOP=1 -f migrations/004_views.up.sql
BEGIN;

CREATE TABLE IF NOT EXISTS materialized_views (
  view_name       TEXT NOT NULL,
  version         INT  NOT NULL,
  definition_hash TEXT NOT NULL,
  rollout_pct     INT  NOT NULL DEFAULT 0,
  status          TEXT NOT NULL DEFAULT 'canary'
                    CHECK (status IN ('canary','promoting','live','rolled_back')),
  definition      JSONB NOT NULL,
  -- Why a rollback happened. NULL until Rollback() is called; never cleared
  -- afterwards, because materialized_views is this project's
  -- deployment-history record for views and a rollback with no recorded
  -- cause is useless as an audit trail.
  rollback_reason TEXT,
  promoted_at     TIMESTAMPTZ,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (view_name, version)
);

CREATE TABLE IF NOT EXISTS view_output (
  view_name    TEXT NOT NULL,
  version      INT  NOT NULL,
  window_start TIMESTAMPTZ NOT NULL,
  window_end   TIMESTAMPTZ NOT NULL,
  value        NUMERIC NOT NULL,
  computed_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  worker_id    TEXT,
  PRIMARY KEY (view_name, version, window_end)
);
CREATE INDEX IF NOT EXISTS idx_view_output_window ON view_output(view_name, version, window_end DESC);

-- Verify the postcondition instead of trusting IF NOT EXISTS: if either
-- table already existed with a different shape (e.g. a hand-created table
-- missing rollback_reason from an earlier partial run), CREATE TABLE IF NOT
-- EXISTS silently does nothing and the migration would report success over
-- a table this build cannot actually use. Mirrors migration 003's
-- postcondition check and store.tablesExist's own probe.
DO $$
BEGIN
    IF to_regclass('public.materialized_views') IS NULL THEN
        RAISE EXCEPTION 'migration 004 did not take effect: materialized_views is still missing';
    END IF;
    IF to_regclass('public.view_output') IS NULL THEN
        RAISE EXCEPTION 'migration 004 did not take effect: view_output is still missing';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'materialized_views'
          AND column_name = 'rollback_reason'
    ) THEN
        RAISE EXCEPTION
            'migration 004 did not take effect: materialized_views exists but has no rollback_reason column '
            '(a pre-existing table with a different shape is shadowing what this migration creates)';
    END IF;
END $$;

COMMIT;
