# MiniEdge Blockchain LedgerLake

Live blockchain event indexer with Delta-Lake-style ACID guarantees.

## Architecture (one-line)

Append-only, versioned transaction log with optimistic concurrency control,
time-travel queries, and automatic rollback on upstream correction — built
in Go on Postgres, validated against real Base L2 reorgs.

See [docs/superpowers/plans/2026-07-23-blockchain-ledgerlake.md](docs/superpowers/plans/2026-07-23-blockchain-ledgerlake.md)
for the implementation plan.
