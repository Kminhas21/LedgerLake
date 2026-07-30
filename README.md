# MiniEdge Blockchain LedgerLake

Live blockchain event indexer with Delta-Lake-style ACID guarantees.

## Architecture (one-line)

Append-only, versioned transaction log with optimistic concurrency control,
time-travel queries, and automatic rollback on upstream correction — built
in Go on Postgres, validated against real Base L2 reorgs.

See [docs/superpowers/plans/2026-07-23-blockchain-ledgerlake.md](docs/superpowers/plans/2026-07-23-blockchain-ledgerlake.md)
for the implementation plan.

## Database setup

Apply every migration in `migrations/`, in filename order, before starting
the indexer.

**On an empty database**, apply all of them:

```bash
for f in migrations/*.up.sql; do
  psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f "$f" || exit 1
done
```

**On a database that already has some migrations**, apply only the ones it
is missing — the startup check below names them. Do not re-run the loop
above: migrations `001` and `002` are not idempotent and abort with
`relation "swap_events" already exists`, which would stop the loop before
it reaches the migration you actually need.

```bash
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/003_commit_log_restore.up.sql
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/004_views.up.sql
```

**`-v ON_ERROR_STOP=1` is not optional.** Without it psql exits 0 even when
a migration failed and rolled back, so the exit code alone is no proof the
schema changed.

There is no migration runner and no `schema_migrations` table yet, so
nothing records which migrations a database has. The startup check is what
tells you; applying them is manual.

Migrations `003` and `004` are each wrapped in `BEGIN`/`COMMIT`, verify
their own postcondition, and are safe to re-run. `001` and `002` are
neither transactional nor re-runnable.

`004` adds `materialized_views` and `view_output` — the registry and
computed output for the derived read models in `internal/views` (rolling
volume, spot price, 1-minute OHLC). Unlike `003`, `004` is **not** in
`store.VerifySchema`'s startup check: `cmd/indexer` never reads or writes
either table, only a future HTTP query layer will, so gating indexer
startup on it would refuse a perfectly healthy indexing setup over tables
it has no use for. See `migrations/004_views.up.sql` and this task's report
for the reasoning.

The indexer verifies at startup that the schema supports what the build
needs and refuses to run otherwise, naming the migration to apply:

```
store: database schema is missing a required migration: this build needs
commit_log.operation to accept 'restore', which migration
003_commit_log_restore.up.sql provides. Apply the pending migrations in order:
    psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/003_commit_log_restore.up.sql
```

That check exists because the failure it replaces is so much worse. A
database missing `003` indexes happily until the first reorg that re-adopts
an orphaned block, then halts with "reorg could not be persisted and cannot
be replayed" — a message pointing at the chain rather than at the migration
nobody ran, and a halt that restarting cannot clear.

## Tests

```bash
export TEST_DATABASE_URL="postgres://ledger:ledger@localhost:5432/ledger?sslmode=disable"
go test ./...
```

Live-database tests skip cleanly when `TEST_DATABASE_URL` is unset. They run
against the same database across packages and serialize with a Postgres
advisory lock (`internal/testdb`), so plain `go test ./...` is correct — no
`-p 1` needed.
