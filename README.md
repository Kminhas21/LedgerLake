# LedgerLake

[![CI](https://github.com/Kminhas21/LedgerLake/actions/workflows/ci.yml/badge.svg)](https://github.com/Kminhas21/LedgerLake/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

LedgerLake records live trades from a blockchain into Postgres, and keeps the
record correct when the blockchain changes its mind.

Blockchains sometimes replace their newest blocks with different ones. Trades
you already stored then never happened. Most tools delete and rebuild.
LedgerLake marks the old rows as withdrawn, stores the replacements, and logs
the correction, so you can always see what changed and when.

It follows one Uniswap V3 pool (WETH/USDC by default) on
[Base](https://base.org). It is written in Go with `database/sql` and pgx, no ORM.

![The LedgerLake Grafana dashboard following live Base blocks](docs/images/dashboard.png)

**Use it to**

- collect a pool's swaps in Postgres and query them over HTTP or SQL
- study a working example of handling data that is corrected after delivery
- see reorg handling, crash recovery and canary rollouts tested against a real
  database

**It is not** a hosted service, a trading tool or a multi-chain indexer. The API
has no login and, like the indexer's metrics on port 9100, listens on every
network interface by default. On a shared network, use a
firewall to block both from other machines.
[Limitations](#limitations) lists what is unfinished or unproven.

## Contents

- **Use it:** [Words to know](#words-to-know) · [Quick start](#quick-start) ·
  [Try it](#try-it) · [Dashboard](#dashboard) · [Run the tests](#run-the-tests) ·
  [Configuration](#configuration) · [Troubleshooting](#troubleshooting) ·
  [Upgrading](#upgrading-an-existing-database) · [Project layout](#project-layout)
- **Understand it:** [The idea](#the-idea-a-reorg-is-a-retroactive-upstream-correction) ·
  [Architecture](#architecture) · [Commit log](#the-commit-log) ·
  [Time travel](#time-travel--and-precisely-what-it-is-not) ·
  [Reorg handling](#reorg-handling) · [Concurrency](#concurrency-control) ·
  [Setup and migrations](#how-setup-and-migrations-work)
- **Look it up:** [HTTP API](#http-api) ·
  [Metrics](#metrics-two-processes-two-registries) ·
  [Limitations](#limitations) · [Where to look](#where-to-look) · [License](#license)

---

## Words to know

| Word | Meaning here |
|---|---|
| **Block** | A numbered batch of transactions. Base adds about five a second. |
| **Swap** | One trade in the pool. Each becomes a row in `swap_events`. |
| **Pool** | A contract holding two tokens that people trade against each other. |
| **Reorg** | The chain replaces its newest blocks with different ones. |
| **Canonical / orphaned** | A row on the current chain / a row a reorg withdrew. Orphaned rows are kept. |
| **Unsafe → safe → finalized** | How sure the chain is about a block. Finalized blocks no longer change. |
| **Commit log** | A numbered history of every change to the swap table. |
| **View** | A price, volume or candle summary worked out from swaps. Not filled in yet, see [Limitations](#limitations) 6. |
| **RPC endpoint** | The URL of a Base node, usually from a provider such as Alchemy. |

There are two programs. The **indexer** follows the chain and writes to
Postgres. The **API** reads from Postgres and answers HTTP requests. You can
run the API without the indexer, but it will have no new data.

---

## Quick start

### 1. Install what you need

- [Go](https://go.dev/dl/) 1.26.12 or newer
- [Docker](https://docs.docker.com/get-docker/) with Compose, running
- A Base **mainnet** RPC key. Alchemy, Infura and QuickNode all offer one; you
  need its `wss://` and `https://` URLs.

On Windows, run every command below in **Git Bash** or WSL, not PowerShell.
Ports 3000, 5432, 8080, 9090 and 9100 must be free.

### 2. Get the code and add your key

```bash
git clone https://github.com/Kminhas21/LedgerLake.git
cd LedgerLake
cp .env.example .env
```

Open `.env` and replace `YOUR_KEY` in `BASE_WS_URL` and `BASE_HTTP_URL`. Git
ignores this file. Do not commit or share it.

### 3. Start the database and dashboard

```bash
./scripts/run_local.sh
```

This starts Postgres, creates the tables, then starts Prometheus and Grafana.
It is safe to run again.

### 4. Start the indexer

```bash
set -a; source .env; set +a
go run ./cmd/indexer
```

The first run downloads and builds dependencies, so it can be silent for a few
minutes. Then it prints `starting indexer` and keeps running. For the first 15 to 20 minutes
it also prints `confidence promotion skipped`; that is normal, because the
chain has not yet confirmed the first block you stored.

### 5. Start the API

Open a second terminal in the same `LedgerLake` folder:

```bash
set -a; source .env; set +a
go run ./cmd/api
```

### 6. Check it

```console
$ curl -s localhost:8080/health
{"status":"ok"}

$ curl -s localhost:8080/tables/swap_events
{"table":"swap_events","row_count":4,"latest_commit":{"version_id":4,"operation":"append","created_at":"2026-12-27T22:50:51.901096-05:00"}}
```

`row_count` grows as trades happen, usually within a minute.

**To stop:** press Ctrl+C in both terminals, then run `docker compose stop`.
Your data stays. Do not use `docker compose down -v`, which deletes it.

**To start again:** repeat steps 3 to 5. The indexer continues from its last
block, one block at a time, so catching up after days or weeks offline takes a
long time. See [Start with an empty database](#start-with-an-empty-database) if
you do not need the gap.

---

## Try it

**Latest trades:**

```bash
curl -s localhost:8080/events
```

The next two examples use block numbers from our own run. Replace them with a
`block_number` from your `/events` output, or you will get an empty list or an
error saying the result is over the row cap.

**Ask with SQL:**

```console
$ curl -s -XPOST localhost:8080/query \
    -d '{"sql":"SELECT block_number, amount0, amount1, confidence FROM swap_events WHERE block_number > 76197330"}'
[{"amount0":"-12473478826388253","amount1":"19510522","block_number":76197333,"confidence":"unsafe"}, ...]
```

Amounts are raw token units from the pool's side: positive went into the pool,
negative came out. In the default pool, `amount0` is WETH (divide by 10^18) and
`amount1` is USDC (divide by 10^6). The row above is 0.0125 WETH bought for
19.51 USDC.

**Stop at an earlier block:** add `AS OF`, or call `/events/{block}`.

```bash
curl -s -XPOST localhost:8080/query \
  -d '{"sql":"SELECT block_number, amount1 FROM swap_events AS OF 76197333"}'
```

**See corrections:** `curl -s localhost:8080/reorgs`. An empty list is normal;
reorgs are rare.

[HTTP API](#http-api) has every route and the SQL that is allowed.

---

## Dashboard

Open <http://localhost:3000> and sign in with `admin` / `admin`. The **LedgerLake
Overview** dashboard is already there. Set the time range to the last 5 minutes
when you have just started, or the graphs look empty.

| Panel | Healthy |
|---|---|
| Ingestor stall signal | 0, green |
| Seconds since the last chain head | a few seconds, green |
| Ingestion lag | 0, or falling while catching up |
| Reorgs detected, Rows orphaned | flat at 0 most of the time |
| Confidence watermarks | both lines step upward |
| Commit log size | climbs as trades arrive |
| View rollout percentage | empty until you register a view |

Red with `indexer not being scraped` means the indexer is not running.

---

## Run the tests

Tests empty their tables, so they use a separate database and refuse any
database whose name does not end in `_test`. Create it once:

```bash
docker exec ledgerlake-postgres createdb -U ledger ledger_test
export TEST_DATABASE_URL="postgres://ledger:ledger@localhost:5432/ledger_test?sslmode=disable"
DATABASE_URL="$TEST_DATABASE_URL" ./scripts/migrate.sh
```

Then:

```bash
go test -p 1 ./...
```

It takes a minute or two. Without `TEST_DATABASE_URL` the database tests are
skipped, so a pass proves much less. Run the `migrate.sh` line again after
adding a migration. CI runs the same tests on every push, plus the race detector
and a vulnerability scan.

One test connects to live Base, and runs only if `TEST_BASE_WS_URL` and
`TEST_BASE_HTTP_URL` are set.

---

## Configuration

All configuration is environment variables. `.env.example` lists every one; you
edit your own copy, `.env`. (`docker-compose.yml`, `prometheus.yml`, `grafana/`
and `deploy/k3s/` configure the infrastructure around the binaries, not the
binaries themselves.)

| Variable | Binary | Required | Default |
|---|---|---|---|
| `DATABASE_URL` | both | yes | — |
| `BASE_WS_URL` / `BASE_HTTP_URL` | indexer | yes | — |
| `POOL_ADDRESS` | indexer | no | WETH/USDC 0.05% (`0xd0b5…f224`) |
| `REORG_LOOKBACK` | indexer | no | `640` blocks (~2 minutes at ~5 blocks/s) |
| `METRICS_ADDR` | indexer | no | `:9100` |
| `PROMOTION_INTERVAL` | indexer | no | `1m` |
| `HTTP_ADDR` | api | no | `:8080` |

Two RPC URLs because HTTP cannot push: `newHeads` needs the WebSocket, while
HTTP answers point queries. There is no `CHAIN_ID` variable — the indexer
verifies it is talking to 8453 against the live connection at startup, and a
check against the node itself cannot be fooled by a stale config value.

**`Client.Logs` asks for one block, by hash.** A backend that is lagging or on
another fork answers "unknown block", which is retried on the next head, rather
than returning a different block's logs or none. It is also one block per
`eth_getLogs`, inside Alchemy's free-tier cap of 10 (`-32600`).

---

## Troubleshooting

| You see | Do this |
|---|---|
| `DATABASE_URL is required` or `BASE_WS_URL is required` | Run `set -a; source .env; set +a` in that terminal first. |
| `bad handshake (HTTP status 401 Unauthorized)` | The RPC key in `.env` is wrong or still says `YOUR_KEY`. |
| `failed to connect to` your database | Run `./scripts/run_local.sh`. If it still fails, check that no other Postgres is using port 5432. |
| `database schema is missing a required migration` | Run `./scripts/migrate.sh`. |
| `no running container named 'ledgerlake-postgres'` | Run `./scripts/run_local.sh`. |
| `refusing database ... its name must end in _test` | Point `TEST_DATABASE_URL` at `ledger_test`. See [Run the tests](#run-the-tests). |
| Port 5432 is already in use | Stop the other Postgres. Changing the port only in `docker-compose.yml` breaks `migrate.sh`, which connects from inside the container. |
| Prometheus or Grafana did not start | Everything else still works. Retry with `docker compose up -d prometheus grafana`. |
| No swaps after several minutes | Check that `Seconds since the last chain head` is low. If it is, the pool is quiet. |
| Lag is large and falls slowly | The indexer is catching up one block at a time. If you do not need the gap, [start with an empty database](#start-with-an-empty-database). |
| Indexer exits with `no verified common ancestor` | A reorg went deeper than `REORG_LOOKBACK`. Raise it in `.env`, run `set -a; source .env; set +a` again, then start the indexer. |

### Start with an empty database

This keeps the old data and starts collecting from the newest block. Stop both
programs, then:

```bash
docker exec ledgerlake-postgres createdb -U ledger ledger_new
```

In `.env`, change the database name at the end of `DATABASE_URL` from `/ledger?` to
`/ledger_new?`. Then, in each terminal, run `set -a; source .env; set +a`. Run
`./scripts/migrate.sh` once, and start both programs again.

---

## Upgrading an existing database

Back up first: a Postgres container's data may be on an anonymous volume. Then
stop the indexer and apply `migrations/005_unfinalized_indexes.up.sql`
(`scripts/migrate.sh` does). The upgrade does not repair old data: a database
where a losing block was already finalized still halts and needs manual repair,
and rows stranded below a finalized block are only warned about. A container
created before the ports moved to loopback keeps publishing on `0.0.0.0` until
it is recreated.

---

## Project layout

```
cmd/indexer/        follows the chain and writes to Postgres
cmd/api/            serves the HTTP API
internal/chain/     RPC client, ingestion, reorg detection, recovery, promotion
internal/store/     database writes, resume point, time travel
internal/query/     the small SQL parser behind POST /query
internal/api/       HTTP handlers
internal/views/     price, volume and candle calculations
internal/control/   view rollout rules
internal/metrics/   Prometheus metrics
internal/testdb/    keeps tests away from real databases
migrations/         database schema, applied in order
scripts/            local setup and migrations
grafana/            dashboard and its setup
deploy/k3s/         Kubernetes manifests, never applied to a cluster
```

**Contributing:** open an issue first for anything large. Add a test with each
change, and run `gofmt -l .`, `go vet ./...` and the tests before a pull request.

---

## The idea: a reorg is a retroactive upstream correction

Every data platform has this problem. A vendor restates last week's numbers.
A partner re-sends a corrected file. An upstream job backfills a window you
already published from. The data you committed was correct when you
committed it, is wrong now, and nothing about the rows themselves tells you
which ones changed.

The common answer is to drop the partition and rebuild. That works, and
throws away the one thing an auditor actually wants: *what did we believe,
when did we stop believing it, and what did we do about it.*

A reorg is that same event, on a source that produces it on its own schedule
and signs every version of the truth. Block 100 was canonical; five seconds
later the chain says a different block 100 won and everything built on the
old one never happened. LedgerLake versions the correction instead of erasing
it:

| Upstream correction | LedgerLake |
|---|---|
| Rows that were true are now false | `swap_events.status` flips `canonical` → `orphaned`. The row is never deleted. |
| The correction is itself an event | One `commit_log` row, `operation='rollback'`, with the affected block range and row count — written in the **same transaction** as the relabelling. |
| The correction can be un-corrected | Chains do return to an abandoned fork. Re-delivery of a block hash flips its rows back and writes `operation='restore'` — deliberately *not* an `append`, because those rows already existed. |
| Derived tables are now stale | View windows overlapping the reorged range are deleted in that same transaction, left absent rather than backfilled with a guess. |
| Some data must never be corrected | Rows marked `finalized` are excluded from every `status` write by a predicate on the DML itself, not a check-then-act guard. |

Rows orphaned and later restored are the case that breaks naive designs, and
it is the case that gets the most test coverage here.

The chain is not the point. It was chosen because it is one of the few real,
free, continuously running sources that genuinely rewrites its own history, so
the correction path can be exercised instead of imagined.

---

## Architecture

```
 Base L2 ws (newHeads) ──► chain.Ingestor ──► chain.ReorgDetector ──► chain.Pipeline ──► Postgres
 Base L2 http ────────────► (backfill, getLogs)   ring of last N       ONE transaction         │
                                                  two-pointer walk      per head               │ read-only
                                                  descends by *hash*,                          ▼
                                                  never by height                          cmd/api :8080
```

That single transaction per head carries all of `MarkOrphaned(ancestor+1 ..
oldTip)`, `RecordCommit('rollback', range, n)`,
`InvalidateAllOverlapping(range)`, `AppendBlock`, `AppendSwapEvent(...)` and
`RecordCommit('restore'|'append', n)`. `cmd/indexer` is the only *process*
that writes `swap_events`, `blocks` and `commit_log`; `cmd/api` never opens a
write transaction against any of them, and the only thing it writes is view
rollout state.

---

## The commit log

```sql
CREATE TABLE commit_log (
  version_id          BIGSERIAL PRIMARY KEY,
  table_name          TEXT NOT NULL,
  operation           TEXT NOT NULL
                        CHECK (operation IN ('append','rollback','restore','schema_change')),
  block_range_start   BIGINT,
  block_range_end     BIGINT,
  affected_row_count  INT  NOT NULL DEFAULT 0,
  parent_version_id   BIGINT REFERENCES commit_log(version_id),
  created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

Rows are never modified after insert. Replaying them in `version_id` order
reconstructs a table's write history.

`restore` is the interesting one. A reorg orphans a fork's rows; if the chain
later returns to that fork, those *exact* rows (same `block_hash`, same
`log_index`) become canonical again. That needs a version — but not an
`append`, because the rows already existed, and recording it as one makes any
replay reconstructing appended-row counts double-count them.

**The invariant the log guarantees:**

```
Σ append + Σ restore − Σ rollback  ==  count(*) WHERE status = 'canonical'
```

`TestPipeline_CommitLogReplaysToTrueStateAcrossAReAdoption` drives that shape
against a live Postgres — five blocks, a reorg orphaning two, a crash, then
the original chain winning so those heights come back under the very hashes
that were orphaned — asserting both the exact operation sequence and the
reconstructed count.

**Replay is count-granular, not per-row.** The log carries block *ranges* and
row *counts*, never row identities: with three competing hashes at one height,
`rollback [4,5] n=2` names neither which two rows nor how they split across
the heights. Per-row reconstruction would need identities this schema does not
have — which is exactly why time travel reads `status` directly.

**A `rollback` row is not a reorg.** Recovery, at startup or in process, discards
unverifiable history above the resume point and writes `operation='rollback'` for it too,
indistinguishably — so counting rollback rows counts *withdrawals*, not
reorgs. That is why `ledgerlake_reorgs_detected_total` comes from the
pipeline's own once-only signal rather than this table, and why `GET /reorgs`
is an audit feed rather than a reorg counter.

---

## Time travel — and precisely what it is not

Reachable two ways: `GET /events/{as_of_block}`, or `AS OF <block>` in a
`POST /query` statement.

`AS OF N` returns **the canonical chain as it stands now, truncated at height
N.** It does not reconstruct what the table looked like when N was the tip. If
a row was canonical at height N and a reorg has since orphaned it, `AS OF N`
will **not** show it — the query reads `status` as it is today, and today the
chain says that row lost.

That is a different question from Delta Lake's `VERSION AS OF` or a
database's `AS OF SYSTEM TIME`, and it is a different question deliberately.
Per-row reconstruction from the commit log is *impossible* with this schema,
not merely unimplemented — see the count-granularity note above and
`Store.TableAsOfBlock`'s doc comment. Claiming otherwise would be the one kind
of wrong answer this codebase works hardest to avoid: a confident one. `AS OF
0` therefore returns no rows, and is not the same query as one with no `AS OF`
clause.

---

## Reorg handling

`ReorgDetector` keeps a bounded ring of recent blocks and looks for two
directly observable conflicts: a *different* block already recorded at the
arriving block's height, or a parent-hash mismatch one height below. Neither
says how deep the reorg goes, so `findCommonAncestor` does a two-pointer walk,
the shape go-ethereum's `core/blockchain.go` uses. The property that makes it
trustworthy: **both pointers move by following a parent link, never by looking
up a height.** Every hash in the walk is reachable from the arriving block by
a chain of parent links, so a node with a stale or divergent view cannot slip
a foreign block in — either it has the exact block asked for, or the fetch
fails loudly.

Four sentinels separate the failure modes, so callers respond by `errors.Is`
rather than by matching message text: `ErrChainGap` is advisory and the block
is still recorded; `ErrFetchBlock` and `ErrStaleBlock` are retryable with
nothing consumed (the latter is the guard against splicing two forks into one
apparent chain); and `ErrNoCommonAncestor` **halts the pipeline**, because the
fork is deeper than `REORG_LOOKBACK` (default 640) and orphaning a guessed
range corrupts the index in a way nothing downstream could detect. Halting is
latched; a restart recovers from the store, not from replaying the head.

The lookback is counted in blocks, but what matters is the time it covers: 640
blocks is about 2 minutes at Base's measured ~5 blocks per second (December
2026). It has to reach past the node's `safe` head, measured at 86 and 222
blocks behind the tip, since anything newer may still be reorganized. The
ancestor walk makes one request per block, so a walk that deep takes about 22
seconds at the measured 23 ms each. Refetching the replaced blocks comes on top;
heads queue meanwhile.

A reorg deeper than one block leaves a hole that later heads refill. If the
chain reorganizes again first, the block above the hole is itself wrong, and
correct refills are refused as stale or cannot be walked back to a common
ancestor. A single refusal is just retried, since a lagging node looks the same.
Once a height has been refused at least 3 times over at least 10 seconds, the
pipeline runs the crash recovery below in process. If the node was only lagging,
that costs a refetch: discarded rows are restored when their blocks come back.

**Crash recovery** resumes from `ResumePoint` — the top of the *contiguous*
run of blocks — not `MAX(block_number)`. A committed reorg rollback deletes
the abandoned fork's `blocks` rows and writes the new fork's block in the
same transaction, so a crash right afterwards leaves history looking like
`1,2,3,_,5'`. Resuming from the maximum steps straight over the hole and
never fetches 4 again — a permanent gap nothing downstream could detect.

**Proven by**, against a live Postgres driven by a scripted RPC fake: crash
before the reorg commit, crash after it, an interrupted backfill, a competing
fork after a crash, the original chain winning after a crash, a reorg reaching
a finalized row, a deep reorg re-ingesting a whole fork, a second reorg before
the first is refilled, and a concurrent finalizer racing the orphaning. **No real Base reorg has ever been observed by
this code** — the argument is that the state machine is exercised over every
ordering that matters, against real transactions, real `READ COMMITTED`
semantics and real constraint enforcement, with a fake in exactly one place.

---

### Confidence tiers

`unsafe → safe → finalized` is what makes `finalized` mean something, and
`chain.ConfidencePromoter` advances it on `cmd/indexer`'s own timer. Each pass
calls `eth_getBlockByNumber` with the literal tags `"safe"` and `"finalized"`
rather than computing "N blocks behind the tip": those tags are the node's own
statement about what it will not reorg, the honest signal to defer to instead
of guessing at someone else's consensus. If a node cannot answer a tag the
whole pass fails with `ErrTagUnsupported` — no fallback to a hardcoded depth,
no promoting against whichever tag resolved — and a failed pass is logged
while the loop keeps ticking, because ingestion is the critical path and
promotion is catch-up work.

A tag says which block the node will not reorg, not that the store holds that
block. After a restart the stored tip may be a fork that lost while the indexer
was down, and finalizing it would make the reorg unresolvable. So each tier is
anchored on a hash: the node's block at the tag, or at the top of the contiguous
stored run when the store is behind, must be the one stored at that height, and
promotion reaches down only as far as the parent hashes link. Otherwise that tier
promotes nothing, logs it, and the next pass tries again.

`store.PromoteConfidence` advances both tables for the same range in one
transaction, so they can never disagree about a height, and the same
DML-predicate discipline as `MarkOrphaned` keeps promotion monotonic: a node
briefly reporting a stale, lower tag can only no-op, never pull a row down.

---

## Concurrency control

Worth being precise, because "OCC" gets used loosely.

**One writer process, two writing goroutines.** `cmd/indexer` is the only
process that writes `swap_events`, `blocks` and `commit_log`, and the
pipeline is the only writer of `commit_log` at all. But that same process
runs `ConfidencePromoter` in its own goroutine, on its own timer, in its own
transactions — writing `swap_events.confidence` and `blocks.confidence` for
ranges the pipeline may be touching at that moment. There *is* a concurrent
writer. `READ COMMITTED` is used because what the invariants need is
atomicity: the orphaning and the version row describing it commit together
or not at all.

**Guards are DML predicates, not check-then-act** — and that concurrent
promoter is exactly why. `MarkOrphaned` carries `AND confidence <>
'finalized'` on the `UPDATE` itself, so a row finalized between the upfront
check and the write is structurally excluded rather than merely unlikely to be
hit, and it re-counts afterwards and aborts if anything changed, because being
silently *skipped* is not the same as being handled. This replaced a
check-then-act version proven racy under `READ COMMITTED`. View rollout uses
the same shape one layer up: read status and percentage, decide legality, then
`UPDATE ... WHERE status = <read> AND rollout_pct = <read>`, with zero rows
matched reported as `ErrLostRace` rather than clobbered.

What is *not* here: multi-writer version-conflict detection on the commit
log. `parent_version_id` is populated and walkable, but it is lineage, not
concurrency control. Accepted, not missed: there is exactly one writer.

---

## How setup and migrations work

`run_local.sh` starts Postgres, polls `pg_isready` rather than sleeping a
guessed number of seconds, runs `scripts/migrate.sh`, and only *then* attempts
Prometheus and Grafana — whose failure is caught and reported rather than
fatal. That order is deliberate: the monitoring stack is the one step that
depends on pulling images from Docker Hub, and when it ran first a failed pull
aborted the script before the database was migrated. Both binaries run on the
host out of `go run`; the `Dockerfile` exists purely so `deploy/k3s/` can
reference an image that builds. Test packages share
one database behind an advisory lock, so `-p 1` keeps the run readable.

**Migrations** are discovered by glob and applied in sorted order, each
wrapped in `BEGIN`/`COMMIT`, guarded with `IF NOT EXISTS`, and followed by a
**postcondition check that fails loudly if the guard silently skipped work
that still needed doing** — `IF NOT EXISTS` reporting success over a table
with the wrong shape is exactly how a migrated-looking database turns out not
to be one. `-v ON_ERROR_STOP=1` is not optional: without it `psql` exits 0
even when a migration failed and rolled back. Both binaries then verify the
schema at startup and refuse to run against a database missing a migration it
needs (`001`–`004`), naming the file to apply — because the failure that
replaces is worse. A database missing `003` indexes happily until the first
reorg that re-adopts an orphaned block, then halts with "reorg could not be
persisted and cannot be replayed", pointing at the chain rather than at the
migration nobody ran. `005` is not checked: it only adds partial indexes over
not-yet-finalized rows, so that promotion does not rescan finalized history.

Each binary caps its database pool at 10 connections.

---

## HTTP API

`cmd/api`, default `:8080`. No auth — local-first project; a real deployment
puts it behind whatever the environment already provides.

```
GET  /health                          liveness (does not touch the DB, on purpose)
GET  /metrics                         Prometheus — API-side collectors only
GET  /events                          most recent canonical swaps, newest first (cap 100)
GET  /events/{as_of_block}            canonical chain truncated at a height, oldest first (max 10,000 rows)
GET  /tables/{name}                   row count, plus latest commit for swap_events
GET  /reorgs                          commit_log rows with operation rollback|restore
GET  /views                           every registered view version and its rollout state
POST /views                           register a new version of a view definition
GET  /views/{name}/output?version=N   computed windows for one version
POST /views/{name}/promote            advance a version's rollout percentage
POST /views/{name}/rollback           retire a version, reason required
POST /query                           one read-only SELECT against swap_events
```

Two things a reader would otherwise assume wrongly: **`/reorgs` is an audit
feed, not a reorg count** (crash recovery writes `rollback` rows too,
indistinguishably); and **`/events` and `/events/{as_of_block}` return
different column sets** — `/events` omits `sender` and `liquidity`, both omit
`parent_hash`, `ingested_at`, `confidence` and `status`, and they sort in
opposite directions. Use `POST /query` for a specific projection.

`/events/{as_of_block}` and `/query` refuse, with a 400, any result above
10,000 rows rather than truncating it; narrow with `POST /query` and a
`block_number` range.

Every non-2xx is `{"error": "..."}` with a matching status — including an
unrecovered panic, which is why this package carries its own recovery
middleware rather than chi's (chi's answers with a bare, bodiless 500). 4xx
messages are written to be shown to a caller; 5xx is always the fixed string
`internal server error`, with the real cause logged server-side, so a
database outage or a leaked DSN can never surface in a response body. Unknown
routes (404) and wrong methods (405, with `Allow`) use the same shape. Database
reads are cut off after 10s (a 500), and both HTTP listeners drop clients that
are slow to send a request or sit idle. Values
the database cannot hold — out-of-range integers, heights or view versions,
malformed timestamps, NUL bytes — are a 400, not a 500.

**`/query` is a hand-written recursive-descent parser** over exactly one
statement shape — no `OR`, parens, `ORDER BY`, joins or aggregates — with
results always ordered by `(block_number, log_index)`.
`=` and `!=` on the address and hash columns ignore hex case.

```
SELECT <cols | *> FROM swap_events [WHERE <col> <op> <lit> [AND ...]] [AS OF <block>]
```

Literals are always bound; identifiers *cannot* be, so they are validated
against the live `information_schema` catalog and re-emitted in the catalog's
spelling. An unrecognised column is an error, never a silent substitution —
`WHERE nonexistent_column = 'x'` quietly becoming `WHERE block_number = 'x'`
is a wrong answer returned with total confidence, which is strictly worse than
a failure. Same reasoning behind the row cap being an error, not a truncation.

**The view rollout routes drive a canary lifecycle** whose state graph is a
table rather than a chain of `if`s: percentage moves forward only, and
`rolled_back` is terminal — not even a self-loop, because a history where "we
rolled this back because it was wrong" can later say `live` again is a history
nobody can trust. Recovery is to register a new version. `rollback_reason` is
required and persisted, and rollout state lives in Postgres and nowhere else
(an earlier design held it in a mutexed struct beside the database — not a
cache but a second source of truth that forgets every decision on restart).

```console
$ curl -s -XPOST localhost:8080/views -d '{"view_name":"ohlc_1m","kind":"ohlc"}'
{"rollout_pct":10,"status":"canary","version":1,"view_name":"ohlc_1m"}

$ curl -s -XPOST localhost:8080/views/ohlc_1m/promote -d '{"version":1,"rollout_pct":50}'
{"rollout_pct":50,"status":"promoting","version":1,"view_name":"ohlc_1m"}

$ curl -s -XPOST localhost:8080/views/ohlc_1m/rollback -d '{"version":1,"reason":"p99 regression"}'
{"reason":"p99 regression","status":"rolled_back","version":1,"view_name":"ohlc_1m"}

$ curl -s -XPOST localhost:8080/views/ohlc_1m/promote -d '{"version":1,"rollout_pct":100}'
{"error":"... control: rolled_back -> live: control: illegal transition"}     # 409
```

---

## Metrics: two processes, two registries

No single endpoint has all of them; scraping only `:8080` shows half the
system. Both registries also carry the standard Go runtime and process
collectors.

```
cmd/api      :8080   ledgerlake_commit_log_size                        gauge
                     ledgerlake_view_rollout_pct{view_name=,version=}  gauge
cmd/indexer  :9100   ledgerlake_reorgs_detected_total{depth_bucket=}   counter
                     ledgerlake_rows_orphaned_total                    counter
                     ledgerlake_ingestion_lag_blocks                   gauge
                     ledgerlake_confidence_safe_height                 gauge
                     ledgerlake_confidence_finalized_height            gauge
                     ledgerlake_ingestor_consecutive_failures          gauge
                     ledgerlake_last_head_timestamp_seconds            gauge
```

Four decisions worth naming. `ledgerlake_view_rollout_pct` is *absent* rather
than zero once a version is rolled back — an absent series and a 0% rollout
are different facts. It is read from `materialized_views` at scrape time, so
every other registered version is reported, across restarts, with its stored
percentage. Reorg counters are incremented only *after* the
transaction commits, so a rolled-back write is never counted. A bind failure
on `:9100` is logged loudly while ingestion continues: instrumentation never
gains the power to stop the indexer. And
`ledgerlake_ingestor_consecutive_failures` exists because lag alone cannot
tell a draining backlog from a wedge — both leave lag elevated, only a wedge
leaves this nonzero. Neither moves if heads stop arriving at all, so
`ledgerlake_last_head_timestamp_seconds` records the last one: alert on
`time() - ledgerlake_last_head_timestamp_seconds > 120`. The indexer also gives
every RPC attempt 15s, and resubscribes after 60s without a head.

`prometheus.yml` scrapes both targets, and `grafana/provisioning/` wires the
datasource and the dashboard into the Grafana service in
`docker-compose.yml`, so they load on startup. See
[Limitations](#limitations) #6 for how far that has actually been exercised —
the honest answer is both, against live Base data, for minutes rather than days.

---

## Limitations

Stated plainly, because the claims above are only worth anything if this
section is honest.

1. **Run against live Base mainnet, but never deliberately soaked.** A ~100
   second run ingested 62 blocks, 6 Swap events and 7 `commit_log` rows, zero
   errors, and `TestNew_Succeeds` passed for the first time in the project's
   history — the client genuinely connects over both WebSocket and HTTP.
   Verified in that run: `eth_chainId` = `0x2105` (8453); `POOL_ADDRESS`
   actively trading; `SwapEventTopic` matching a real log (never checked
   before — it had been hardcoded from the event signature); an unbroken
   `commit_log` version chain 1 → 7 on production data; price math landing
   near $1,915–1,919/WETH from both the amounts and the tick, confirming
   token ordering and ×10^12 scaling; and the block tags `latest` 49694169 /
   `safe` 49694144 / `finalized` 49693581, supported and correctly ordered,
   which is what the confidence design rests on — moving the tier
   distribution from all-`unsafe` to `safe=27 / unsafe=48`. Repeated in
   December 2026 after the RPC paths were reworked, with a hard kill, an
   offline gap and a restart in the middle: 304 consecutive blocks, every
   parent hash linking, `commit_log` replaying to the canonical count, no
   errors. Base was producing about five blocks a second by then. A
   separate 15-minute run stored 4,505 consecutive blocks and saw the first
   436 promoted to `finalized`; 60 stored hashes sampled across it all matched
   the node.
2. **A longer run found a real defect, and it is fixed.** An accidental
   unattended run stayed up against live Base for four days. The first ~13.6
   hours ingested cleanly — ~24,000 blocks, 2,379 append commits, zero
   crashes, zero corruption, and the promoter advanced 3,424 `swap_events` all
   the way to `finalized`, the strongest evidence this project has that the
   pipeline holds up past a smoke test. It then wedged **permanently**: an
   HTTP 429 was retried on the next chain head, every two seconds, forever,
   because nothing backed off and nothing escalated a stall that looked
   identical to a healthy node on every metric that existed. The gap reached
   ~140,700 blocks. `chain.Client` now retries only 429/5xx with exponential
   backoff and full jitter, honoring cancellation, **bounded to 5 attempts per
   call** — a first version retried without limit, which fixed the incident
   and opened a narrower blind spot: one call whose failure never self-clears
   would hold `processBlock` blocked for the whole outage, freezing every
   metric and log line that only fires when it returns. Covered by tests
   against fakes and a real (non-Base) HTTP server, not re-run against live
   Base — a rate-limited key would burn quota without proving anything a test
   cannot.
3. **No real Base reorg has ever been observed by this code.** Base reorgs
   are shallow and infrequent. Reorg handling is proven against a live
   Postgres with a scripted RPC fake, across crash recovery, competing forks
   and an original-chain-wins re-adoption. That is a strong claim and a
   different one from "validated in production." Likewise the confidence
   promoter's `ErrTagUnsupported` path, which needs a node lacking a tag and
   is proven only against a scripted `TagFetcher`.
4. **`AS OF` is not `VERSION AS OF`, and replay is count-granular** — both
   schema-level limits, not to-dos.
5. **Schema evolution exists in the store layer and has no caller.**
   `Store.AddColumn` widens a table by one nullable column and writes a
   `schema_change` version in the same transaction, with a character allowlist
   on identifiers and a fixed type table whose own strings are emitted rather
   than the caller's; the query layer reads its column list from
   `information_schema`, so a runtime-added column is immediately selectable.
   It is tested against a live Postgres. But neither binary calls it and no
   endpoint exposes it, so `schema_change` rows do not occur in practice — a
   capability of `internal/store`, not of the running system.
6. **`view_output` is invalidated but never populated.** Reorg invalidation
   deletes overlapping windows in the reorg's own transaction, but no refresh
   job writes them, so `GET
   /views/{name}/output` returns `[]` in practice — the rollout control plane
   is fully reachable (register, promote, roll back) but what it rolls out has
   no output behind it ([#21](https://github.com/Kminhas21/LedgerLake/issues/21)). On the dashboard side, the provisioned Grafana
   was run in December 2026 (13.2) against a live indexer and API: both
   scrape targets were up and all eight data panels rendered. No panel has
   ever drawn a real reorg, because none has been observed (see 3).
7. **k3s manifests exist but have never been applied to a cluster.**
   `deploy/k3s/` has a Namespace, a migrations Job, and Deployments/Service
   for both binaries; `docker build` was verified locally. There is no
   Kubernetes cluster in this environment, so no Job has run and no
   Deployment has reached Ready. `ingestor.yaml` also has no Service, so an
   in-cluster Prometheus could not discover its `:9100` — see
   `deploy/k3s/README.md`.
8. **Single pool, single chain, no auth, no pagination beyond the row cap.**
   Deliberate scope choices for a project meant to demonstrate the ledger
   semantics rather than operate a service.
9. **Catching up after long downtime is slow.** Missed blocks are fetched one at
   a time, and Base adds about 430,000 a day. There is no bulk catch-up and no
   way to skip a gap in an existing database
   ([#22](https://github.com/Kminhas21/LedgerLake/issues/22)).
10. **One failed request restarts a deep ancestor walk.** A node that keeps
    throttling could delay resolving a very deep reorg
    ([#27](https://github.com/Kminhas21/LedgerLake/issues/27)).

---

## Where to look

The doc comments are the design document; they carry the reasoning, the
rejected alternatives, and in several cases the specific bug that motivated
the current shape.

| File | What it decides |
|---|---|
| `internal/store/time_travel.go` | Why `AS OF` cannot be `VERSION AS OF` with this schema |
| `internal/store/reorg_store.go` | Orphaning under a concurrent finalizer; why `ResumePoint` ≠ `MAX(block_number)` |
| `internal/chain/reorg.go` | Two-pointer ancestor walk, fetch-by-hash, the four sentinels |
| `internal/chain/pipeline.go` | One transaction per head; why a `ReorgEvent` is once-only |
| `internal/chain/retry.go` | Why only 429/5xx are retried, and why the budget is per call |
| `internal/query/executor.go` | Why identifiers cannot be bind parameters, and what that forces |
| `internal/api/reorgs_handler.go` | Why a `rollback` count is not a reorg count |
| `migrations/` | Schema, with postcondition checks on every migration |

---

## License

[MIT](LICENSE). The binaries also contain third-party modules under their own
licenses, notably go-ethereum (LGPL-3.0), whose terms apply if you distribute
a built binary or image.
