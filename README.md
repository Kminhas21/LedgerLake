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
the indexer:

```bash
for f in migrations/*.up.sql; do
  psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f "$f" || exit 1
done
```

**`-v ON_ERROR_STOP=1` is not optional.** Without it psql exits 0 even when
a migration failed and rolled back, so the exit code alone is no proof the
schema changed. Each migration is wrapped in `BEGIN`/`COMMIT` and applies
completely or not at all, and re-running one is harmless.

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
