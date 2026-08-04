# MiniEdge Blockchain LedgerLake

Live blockchain event indexer with Delta-Lake-style ACID guarantees.

## Architecture (one-line)

Append-only, versioned transaction log with optimistic concurrency control,
time-travel queries, and automatic rollback on upstream correction — built
in Go on Postgres, validated against real Base L2 reorgs.

See [docs/superpowers/plans/2026-07-23-blockchain-ledgerlake.md](docs/superpowers/plans/2026-07-23-blockchain-ledgerlake.md)
for the implementation plan.

## Local development environment

`./scripts/run_local.sh` brings up Postgres, Prometheus, and Grafana via
Docker Compose (`docker-compose.yml`), waits for Postgres to actually
accept connections (not a fixed `sleep`), and applies every migration. It
does **not** start the indexer or the API — there is no Dockerfile in this
project, and both binaries run on the host, straight out of `go run`,
which is how all development and testing on this project has actually been
done. The script prints the exact commands to run them once infrastructure
is up.

```bash
cp .env.example .env   # then fill in BASE_WS_URL / BASE_HTTP_URL
./scripts/run_local.sh
```

## Database setup

`scripts/migrate.sh` applies every migration under `migrations/` on its
own, discovering `migrations/*.up.sql` by glob and applying them in sorted
order — so a migration added later is picked up automatically, with
nothing here to fall out of date. It reads `DATABASE_URL` from `.env` if
present, otherwise from the environment.

```bash
./scripts/migrate.sh
```

**`-v ON_ERROR_STOP=1` is not optional** (and `migrate.sh` always passes
it). Without it psql exits 0 even when a migration failed and rolled back,
so the exit code alone is no proof the schema changed.

Every migration in `migrations/` — `001` through `004` — is safe to
re-run: `001`, `002`, and `004` use `CREATE TABLE`/`CREATE INDEX IF NOT
EXISTS`, `003` uses a transactional `DROP CONSTRAINT IF EXISTS` / `ADD
CONSTRAINT` pair, and every one of them is wrapped in `BEGIN`/`COMMIT` and
followed by a postcondition check that fails loudly if the guard clause
silently skipped work that still needed to happen. Running `migrate.sh`
twice is a clean no-op, not a half-applied database. (`001` and `002` were
not always like this — see this task's report for the incident that made
it worth fixing: a setup loop that applied every migration on every run
worked once and broke the moment it was re-run, aborting on `001` before
it ever reached the migration the operator actually needed.)

There is no migration runner and no `schema_migrations` table — nothing
records which migrations a database has independently of the schema
itself. The startup check below is what tells you what's missing;
`migrate.sh` re-applying everything (safely) is how you fix it.

`004` adds `materialized_views` and `view_output` — the registry and
computed output for the derived read models in `internal/views` (rolling
volume, spot price, 1-minute OHLC), and the tables `cmd/api`'s `/views`
endpoints read and write. `store.VerifySchema` checks for `004` the same
way it checks for `001`–`003`: both `cmd/indexer` and `cmd/api` refuse to
start against a database missing it.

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
