# LedgerLake

An append-only commit log over Postgres with time travel, schema evolution,
and versioned rollback when the upstream **retroactively rewrites data it
already delivered**. Written in Go, `database/sql` + pgx, no ORM.

The upstream here is Base L2 and the workload is Uniswap V3 `Swap` events.
The chain is not the point — it was chosen because it is one of the few
real, free, continuously-running sources that genuinely rewrites its own
history, so the correction path can be exercised instead of imagined.

**Status:** every subsystem below is implemented and tested against a live
Postgres, and `cmd/indexer` has now also run once against live Base
mainnet — a ~100-second smoke test, 62 blocks and 6 real Swap events, zero
errors. See [Limitations](#limitations), which is specific about what that
run does and does not prove.

---

## The idea: a reorg is a retroactive upstream correction

Every data platform has this problem. A vendor restates last week's
numbers. A partner re-sends a corrected file. An upstream job backfills a
window you already published from. The data you committed was correct when
you committed it, and is wrong now, and nothing about the rows themselves
tells you which ones changed.

The common answer is to drop the partition and rebuild. That works and
throws away the one thing an auditor actually wants: *what did we believe,
when did we stop believing it, and what did we do about it.*

A blockchain reorganization is that same event, on a source that produces it
on its own schedule and signs every version of the truth. Block 100 was
canonical; five seconds later the chain says a different block 100 won and
everything built on the old one never happened.

LedgerLake versions the correction instead of erasing it:

| Upstream correction | LedgerLake |
|---|---|
| Rows that were true are now false | `swap_events.status` flips `canonical` → `orphaned`. The row is never deleted. |
| The correction is itself an event | One `commit_log` row, `operation='rollback'`, with the affected block range and row count — written in the **same transaction** as the relabelling. |
| The correction can be un-corrected | Chains do return to an abandoned fork. Re-delivery of a block hash flips its rows back and writes `operation='restore'` — deliberately *not* an `append`, because those rows already existed. |
| Derived tables are now stale | View output windows overlapping the reorged range are deleted in that same transaction. They are left absent rather than backfilled with a guess. |
| Some data must never be corrected | Rows marked `finalized` are excluded from every `status` write by a DML predicate on the statement itself, not by a check-then-act guard. A row reaches `finalized` by a periodic promoter driven off the connected node's own tags — see [Confidence tier promotion](#confidence-tier-promotion). |

Rows orphaned and later restored are the case that breaks naive designs, and
it is the case that gets the most test coverage here.

---

## Architecture

```
   Base L2                                  Base L2
   WebSocket (newHeads)                     HTTP (getBlockByHash / getLogs / getBlockByNumber)
        │                                        │
        ▼                                        │
   ┌──────────────────────┐                      │
   │ chain.Ingestor       │ head loop            │
   │  verifies chain id   │ gap backfill         │
   │  8453 at startup     │                      │
   └──────────┬───────────┘                      │
              │ Block + decoded Swap logs        │
              ▼                                  │
   ┌──────────────────────┐  BlockByHash — by    │
   │ chain.ReorgDetector  │◄─ *hash*, never by ──┘
   │  ring of last N      │  height. A height is
   │  blocks              │  not a stable id near
   │  two-pointer walk    │  the tip; a hash is.
   └──────────┬───────────┘
              │ nil  |  ReorgEvent{OldTip, NewTip, CommonAncestor, Depth}
              ▼
   ┌────────────────────────────────────────────────────────┐
   │ chain.Pipeline - ONE Postgres transaction per head      │
   │   MarkOrphaned(ancestor+1 .. oldTip)                    │
   │   RecordCommit('rollback', range, n)                    │
   │   InvalidateAllOverlapping(range)  -> view_output       │
   │   AppendBlock + AppendSwapEvent(...)                    │
   │   RecordCommit('restore'|'append', n)                   │
   └──────────┬─────────────────────────────────────────────┘
              ▼
        ┌─────────────────────────────────────────────┐
        │ Postgres                                    │
        │   swap_events  append-only; `status` is the │
        │                only mutable label           │
        │   commit_log   append-only; never UPDATEd   │
        │   blocks, materialized_views, view_output   │
        └─────────────────┬───────────────────────────┘
                          │ read-only
                          ▼
        ┌─────────────────────────────────────────────┐
        │ cmd/api :8080   query.Parse → query.Execute │
        │                 control.Promote / Rollback  │
        └─────────────────────────────────────────────┘
```

Two binaries. `cmd/indexer` is the only writer of `swap_events`, `blocks`
and `commit_log`. `cmd/api` never opens a write transaction against any of
them; the only thing it writes is view rollout state.

---

## The commit log

```sql
CREATE TABLE commit_log (
  version_id          BIGSERIAL PRIMARY KEY,
  table_name          TEXT        NOT NULL,
  operation           TEXT        NOT NULL
                        CHECK (operation IN ('append','rollback','restore','schema_change')),
  block_range_start   BIGINT,
  block_range_end     BIGINT,
  affected_row_count  INT         NOT NULL DEFAULT 0,
  parent_version_id   BIGINT REFERENCES commit_log(version_id),
  created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

Rows are never modified after insert. Replaying them in `version_id` order
reconstructs the write history of a table.

`restore` exists because of migration `003`, and it is the interesting one.
A reorg orphans a fork's rows; if the chain later returns to that fork,
those *exact* rows (same `block_hash`, same `log_index`) become canonical
again. That is a real change and needs a version — but it is not an append,
because the rows already existed. Recording it as one makes any replay that
reconstructs appended-row counts double-count them.

**The invariant the log actually guarantees:**

```
Σ append + Σ restore − Σ rollback  ==  count(*) WHERE status = 'canonical'
```

`internal/chain/pipeline_test.go`'s
`TestPipeline_CommitLogReplaysToTrueStateAcrossAReAdoption` drives the whole
shape against a live Postgres — five blocks, a reorg orphaning two, a crash,
then the original chain winning so those two heights come back under the
very hashes that were orphaned — and asserts the operation sequence and the
reconstructed count:

```go
assert.Equal(t, []string{
    "append", "append", "append", "append", "append",
    "rollback", "append",          // reorg, then the losing fork's tip
    "rollback", "restore", "restore", "append",   // restart discard, re-adoption, new height
}, ops)
// replaying commit_log must reconstruct the canonical row count the table actually holds
assert.Equal(t, actual, replayed)
```

**Replay is count-granular, not per-row.** `commit_log` carries block
*ranges* and row *counts*, never row identities. With three competing block
hashes at one height, `rollback [4,5] n=2` names neither which two rows nor
how the two split across the heights. Per-row reconstruction would need row
identities in the log; this schema does not have them, which is exactly why
time travel reads `swap_events.status` directly rather than deriving it from
the log.

---

## Time travel — and precisely what it is not

```
GET /events/{as_of_block}
POST /query  {"sql": "SELECT ... FROM swap_events AS OF 12345"}
```

`AS OF N` returns **the canonical chain as it stands now, truncated at
height N.** It does not reconstruct what the table looked like when N was
the tip.

If a row was canonical at height N, and a reorg has since orphaned it, `AS
OF N` will **not** show it — the query reads `status` as it is today, and
today the chain says that row lost.

That is a different question from Delta Lake's `VERSION AS OF` or a
database's `AS OF SYSTEM TIME`, and it is a different question deliberately.
Per-row reconstruction from the commit log is *impossible* with this schema,
not merely unimplemented — see the count-granularity note above, and the doc
comment on `Store.TableAsOfBlock` in `internal/store/time_travel.go`, which
is where the reasoning lives. Claiming otherwise would be the one kind of
wrong answer this codebase works hardest to avoid: a confident one.

`AS OF 0` therefore returns no rows, and is not the same query as one with
no `AS OF` clause.

---

## Schema evolution

`Store.AddColumn` widens a table by one nullable column and writes a
`schema_change` version into the same commit log as the data changes, in the
same transaction:

```go
version, added, err := s.AddColumn(ctx, tx, "swap_events", "usd_value", "NUMERIC")
```

Three decisions worth naming:

- **Identifiers cannot be bind parameters.** `$1` binds a *value*; Postgres
  cannot splice one into a statement's structure, and `ALTER TABLE $1` is not
  legal SQL. So identifiers must be interpolated as text — which means the
  only real defense is a character allowlist on names (`isSafeIdent`) plus a
  fixed type table whose *own* string is emitted, never the caller's. The
  query layer hits the same wall for column names and answers it the same
  way: validate against the catalog, emit the catalog's spelling.
- **Every added column is nullable, by construction.** `ADD COLUMN ... NOT
  NULL` with no default fails against a non-empty table. The allowed-types
  map contains bare type names only, so `NOT NULL`/`DEFAULT`/`CHECK` cannot
  be smuggled through.
- **A duplicate call is not a second version.** Adding a column that already
  exists returns `(0, false, nil)` and writes no `commit_log` row. A version
  must correspond to a real change.

The query layer reads the column list from `information_schema` rather than
hardcoding it, so a column added at runtime is immediately selectable —
including through `SELECT *`, which re-reads the catalog unconditionally
rather than trusting its cache. A stale cache there would silently return 17
of 18 columns, which is the same defect as truncating a result set, one axis
over.

---

## Reorg handling

`ReorgDetector` keeps a bounded ring of recent blocks and looks for two
directly observable conflicts: a *different* block already recorded at the
arriving block's height, or a parent-hash mismatch one height below. Neither
says how deep the reorg goes, so `findCommonAncestor` does a two-pointer
walk — the same shape go-ethereum's `core/blockchain.go` uses — reducing
both chains to a common height and stepping back in lockstep until the
hashes match.

The property that makes it trustworthy: **both pointers move by following a
parent link, never by looking up a height.** The new chain descends via
`BlockByHash` on the hash it currently holds; the old chain descends through
the ring's own `parent_hash` fields. Every hash in the walk is reachable
from the arriving block by a chain of parent links, so a node with a stale
or divergent view cannot slip a foreign block into it — either it has the
exact block asked for, or the fetch fails loudly. Each fetched block is
re-checked against what was asked for (hash matches, height matches) before
it is used.

Sentinel errors, so callers separate failure modes with `errors.Is` rather
than by matching message text — and they need genuinely different responses:

| Sentinel | Meaning | Pipeline response |
|---|---|---|
| `ErrChainGap` | Advisory. Nothing recorded at the parent height, so continuity is unverified. Normal after a WebSocket reconnect. | Log and continue; the block is still recorded. |
| `ErrNoCommonAncestor` | The fork is deeper than the lookback window, or history has a hole below the fork point. | **Halt.** Orphaning a guessed range corrupts the index in a way nothing downstream could detect. |
| `ErrFetchBlock` | The node failed, or its answer failed a provenance check. | Retryable — the detector rejected the block before touching its ring. |
| `ErrStaleBlock` | A block fetched *by height* during gap backfill contradicts what the block above it already names as its parent — a lagging peer answering from a fork it has not yet abandoned. | Retryable, and nothing is recorded or consumed. Splicing two forks into one apparent chain is the failure this prevents. |

`REORG_LOOKBACK` (default 64) is what bounds this: a reorg reaching further
back than the retained history halts the pipeline rather than guessing.
Halting is a latched state; a restart recovers from the store, not from
replaying the head.

**Crash recovery** resumes from `ResumePoint` — the top of the *contiguous*
run of blocks — not from `MAX(block_number)`. A committed reorg rollback
deletes the abandoned fork's `blocks` rows and writes the new fork's block
in the same transaction, so a crash right afterwards leaves history looking
like `1,2,3,_,5'`. Resuming from the maximum steps straight over the hole
and never fetches 4 again — a permanent gap nothing downstream could detect.

### What this is proven by

Against a live Postgres, driven by a scripted RPC fake: crash before the
reorg commit, crash after it, an interrupted backfill, a second competing
fork after a crash, the original chain winning after a crash, a reorg
reaching a finalized row, a deep reorg re-ingesting a whole fork, and a
concurrent finalizer racing the orphaning. The full suite — every package
in this repo — runs green against it.

**No real Base reorg has ever been observed by this code.** The correctness
argument is: the state machine is exercised over every ordering that
matters, against real Postgres transactions, real `READ COMMITTED` semantics
and real constraint enforcement — with a fake in exactly one place, the RPC
node.

---

## Confidence tier promotion

`unsafe → safe → finalized` is not just a label on `swap_events` and
`blocks`; it is what makes `finalized` mean something. Nothing about the
schema promotes a row on its own — something has to look at the chain and
decide, and that is `internal/chain.ConfidencePromoter`, driven by
`cmd/indexer` on its own timer (`PROMOTION_INTERVAL`, default `1m`).

**Driven by the node's own watermarks, not a confirmation count.** Each
pass calls `eth_getBlockByNumber` with the literal tags `"safe"` and
`"finalized"` (`Client.BlockByTag`) rather than computing "N blocks behind
the tip." Those tags are the connected node's own statement about what it
will not reorg — the honest signal to defer to, instead of this codebase
guessing at someone else's consensus. If a node cannot answer a tag —
unsupported, or the chain has produced nothing for it yet — `BlockByTag`
returns `ErrTagUnsupported` and the whole pass fails: no fallback to a
hardcoded depth, no promoting against whichever tag happened to resolve.
The failure is logged and the next tick retries with fresh values.

**One transaction, both tables, monotonic.** `store.PromoteConfidence`
advances `blocks` and `swap_events` for the same height range in a single
transaction, so the two can never disagree about a height's confidence. A
row only ever moves up a tier — `confidence <> 'finalized'` and
`confidence NOT IN ('safe','finalized')` guard the two `UPDATE`s the same
way `MarkOrphaned`'s own predicate does, so a node briefly reporting a
stale, lower tag can only no-op against data already promoted past it,
never pull it back down. Only `status = 'canonical'` rows in `swap_events`
are eligible; `blocks` needs no equivalent filter because `MarkOrphaned`
deletes an orphaned height's row outright rather than relabelling it.

**Never fatal to ingestion.** Promotion runs in its own goroutine against
its own timer inside `cmd/indexer`, stopped by the same `context.Context`
cancellation as the metrics listener. A failed pass — an RPC error, a
database error — is logged and the loop keeps ticking; it can never stop
`ix.Run`. Ingestion is the critical path here, promotion is catch-up work.

**What this makes live for the first time:** `MarkOrphaned`'s refusal to
touch a finalized row (`ErrFinalizedInRange`) was, before this, a guard
protecting a state nothing ever reached — every row stayed `unsafe`
forever. It is reachable now. A reorg deep enough to reach genuinely
finalized data is a correct, loud halt (`Pipeline.Resume` already handles
this exact case — see the crash-recovery tests), not a bug this task had to
work around.

**Verified against a live Base node.** A live pass against Base mainnet
returned `latest` 49694169, `safe` 49694144 (25 blocks / ~50s behind head),
`finalized` 49693581 (588 blocks / ~20min behind head) — both tags
supported and correctly ordered, which is what this whole design rests on.
The same run reported `blocks_to_safe=27`, `swap_events_to_safe=1`, and
moved the tier distribution from all-`unsafe` to `safe=27 / unsafe=48`. What
is tested, against a live Postgres with a scripted `TagFetcher`: the tier
boundary is exact at both watermarks, a finalized row survives a later pass
reporting a lower watermark, an orphaned row is never promoted at any tier,
the two tables agree after a pass, a failing pass does not stop later
ticks, and the tag-unsupported path fails with a distinguishable error
rather than silently substituting anything.

---

## Concurrency control

Worth being precise, because "OCC" gets used loosely:

- **Ingestion is single-writer.** `cmd/indexer` is the only process that
  writes `swap_events`, `blocks` and `commit_log`. Transactions run at
  `READ COMMITTED` because what the invariants need is *atomicity* — the
  orphaning and the version row that describes it commit together or not at
  all — not isolation from writers that do not exist.
- **Guards are DML predicates, not check-then-act.** `MarkOrphaned` carries
  `AND confidence <> 'finalized'` on the `UPDATE` itself, so a row finalized
  between the upfront check and the write is structurally excluded rather
  than merely unlikely to be hit. It then re-counts after the writes and
  aborts if anything changed, because being silently *skipped* is not the
  same as being handled. This pattern replaced a check-then-act version that
  was proven racy under `READ COMMITTED`.
- **View rollout uses compare-and-swap.** `control.Promote`/`Rollback` read
  the current status, decide legality, then `UPDATE ... WHERE status = <the
  status just read>`. Zero rows matched means another writer got there
  first, and that is reported as `ErrLostRace` rather than clobbered.

What is *not* here: multi-writer version-conflict detection on the commit
log itself — a second writer reading version N, writing N+1, and aborting on
conflict. There is one writer, so there is nothing to conflict with.

`parent_version_id` is populated and walkable, but it is lineage, not
concurrency control. `store.RecordCommit` derives it itself, inside the
`INSERT`, as the current tip of that `table_name`'s chain (`SELECT
MAX(version_id) FROM commit_log WHERE table_name = $1`) — so every commit
after a table's first names its immediate predecessor, and following
`parent_version_id` back from any version reconstructs that table's whole
history in order. Two tables' chains interleave in `version_id` space
(it's one global `BIGSERIAL`) but each chain is still totally ordered
within itself. Two concurrent `RecordCommit` calls for the same table
could in principle read the same tip and fork the chain — accepted, not
missed, for the same single-writer reason as everything else in this
section, and documented at the derivation itself in
`internal/store/swap_events.go`. No version-conflict check was added
alongside it: that would be building OCC for a writer count this system
does not have.

---

## The view control plane

Materialized view *definitions* are versioned and rolled out through a
canary lifecycle, with the state graph encoded as a table rather than a
chain of `if`s:

```
canary ──► canary | promoting | live | rolled_back
promoting ──► promoting | live | rolled_back
live ──► live | rolled_back
rolled_back ──► (nothing — terminal, not even itself)
```

Bands: `pct <= 10` is `canary`, `pct >= 100` is `live`, between is
`promoting`. Percentage moves forward only. `rolled_back` is terminal
because a rollout history where "we rolled this back because it was wrong"
can later say `live` again is a history nobody can trust; recovery is to fix
the definition and register a new version. `rollback_reason` is required and
persisted — a rollback with no recorded cause is useless as an audit trail.

Rollout state lives in Postgres and nowhere else. An earlier design held it
in a mutexed struct beside the database, which is not a cache but a second
source of truth: it starts every process at canary/10% regardless of what
the database says, and a restart silently forgets every rollout decision.

---

## HTTP API

`cmd/api`, default `:8080`. No auth — this is a local-first project; a real
deployment puts it behind whatever the environment already provides.

```
GET  /health                      liveness (does not touch the DB, on purpose)
GET  /metrics                     Prometheus — API-side collectors only, see below
GET  /events                      most recent canonical swaps, newest first (cap 100)
GET  /events/{as_of_block}        canonical chain truncated at a height
GET  /tables/{name}               row count + latest commit_log entry
GET  /reorgs                      commit_log rows a reorg produced (rollback/restore)
GET  /views                       every registered view version and its rollout state
GET  /views/{name}/output?version=N   computed windows for one version
POST /views/{name}/promote        advance a version's rollout percentage
POST /views/{name}/rollback       retire a version, reason required
POST /query                       one read-only SELECT against swap_events
```

Every non-2xx is `{"error": "..."}` with a matching status. 4xx messages are
written to be shown to a caller; 5xx is always the fixed string `internal
server error`, with the real cause logged server-side — a database outage or
a leaked DSN can never surface in a response body.

> The responses below were captured from a real run of `cmd/api` against a
> local Postgres holding only test-suite fixtures. Hashes like
> `0xblock1-canonical-0` are fixtures, not chain data; JSON is wrapped for
> width but otherwise verbatim. `cmd/api` has still only been exercised
> against these fixtures — the live Base run (see
> [Limitations](#limitations) #1) drove `cmd/indexer` end to end, not this
> HTTP layer.

```console
$ curl -s localhost:8080/events
[{"amount0":"1000","amount1":"-400","block_hash":"0xblock1-canonical-0",
  "block_number":1,"block_timestamp":"2024-06-01T08:00:00-04:00","id":1,
  "log_index":0,"pool_address":"0xd0b53d9277642d899df5c87a3966a349a798f224",
  "sqrt_price_x96":"79228162514264337593543950336","tick":0,"tx_hash":"0xtx1-0"}]

$ curl -s localhost:8080/events/0        # truncated below the first block
[]

$ curl -s localhost:8080/tables/swap_events
{"table":"swap_events","row_count":1}

$ curl -s localhost:8080/reorgs
[]
```

The query layer is a hand-written recursive-descent parser over one
statement shape:

```
SELECT <cols | *> FROM swap_events [WHERE <col> <op> <lit> [AND ...]] [AS OF <block>]
```

No `OR`, no parens, no `ORDER BY`, no joins, no aggregates — results always
come back ordered by `(block_number, log_index)`, the only ordering this
table is ever read in. Literals are always bound; identifiers are always
validated against the live catalog and re-emitted in the catalog's own
spelling.

```console
$ curl -s -XPOST localhost:8080/query -H 'Content-Type: application/json' \
    -d '{"sql":"SELECT block_number, tick, amount0 FROM swap_events WHERE block_number >= 1 AS OF 100"}'
[{"amount0":"1000","block_number":1,"tick":0}]

$ curl -s -XPOST localhost:8080/query -H 'Content-Type: application/json' \
    -d '{"sql":"DELETE FROM swap_events"}'
{"error":"query: expected SELECT, found \"DELETE\" at offset 0"}          # 400

$ curl -s -XPOST localhost:8080/query -H 'Content-Type: application/json' \
    -d '{"sql":"SELECT nope FROM swap_events"}'
{"error":"query: invalid query: query: unknown column \"nope\" in the SELECT list;
 swap_events has: id, block_number, block_hash, parent_hash, log_index, tx_hash,
 pool_address, sender, amount0, amount1, sqrt_price_x96, tick, liquidity,
 block_timestamp, ingested_at, confidence, status"}                       # 400
```

An unrecognised column is an error, never a silent substitution. `WHERE
nonexistent_column = 'x'` quietly becoming `WHERE block_number = 'x'` is a
wrong answer returned with total confidence, which is strictly worse than a
failure. Same reasoning behind the `MaxRows` cap being an error rather than
a truncation: a silently shortened result set is indistinguishable, to the
caller, from a complete one.

Control plane, end to end — starting from a registered `ohlc_1m` v2 sitting
at canary/10%. Every request below carries `-H 'Content-Type:
application/json'`, elided for width:

```console
$ curl -s -XPOST localhost:8080/views/ohlc_1m/promote -d '{"version":2,"rollout_pct":50}'
{"rollout_pct":50,"status":"promoting","version":2,"view_name":"ohlc_1m"}

$ curl -s -XPOST localhost:8080/views/ohlc_1m/promote -d '{"version":2,"rollout_pct":25}'
{"error":"control: promote ohlc_1m v2: rollout percentage must increase
 (currently 50%, requested 25%): control: illegal transition"}            # 409

$ curl -s -XPOST localhost:8080/views/ohlc_1m/rollback \
    -d '{"version":2,"reason":"p99 regression on the 1m bucket"}'
{"reason":"p99 regression on the 1m bucket","status":"rolled_back","version":2,"view_name":"ohlc_1m"}

$ curl -s -XPOST localhost:8080/views/ohlc_1m/promote -d '{"version":2,"rollout_pct":100}'
{"error":"control: promote ohlc_1m v2: control: rolled_back -> live: control: illegal transition"}  # 409
```

---

## Metrics: two processes, two registries

There is no single endpoint with all of them. Scraping only `:8080` shows
half the system.

**`cmd/api` on `HTTP_ADDR` (default `:8080`), `GET /metrics`:**

```
ledgerlake_commit_log_size                              gauge   rows in commit_log
ledgerlake_view_rollout_pct{view_name=,version=}        gauge   current rollout %
```

`ledgerlake_view_rollout_pct` is *absent* rather than zero once a version is
rolled back — an absent series and a 0% rollout are different facts:

```console
$ curl -s localhost:8080/metrics | grep ledgerlake_view_rollout
ledgerlake_view_rollout_pct{version="3",view_name="ohlc_1m"} 100

$ curl -s -XPOST localhost:8080/views/ohlc_1m/rollback -d '{"version":3,"reason":"demo"}' >/dev/null
$ curl -s localhost:8080/metrics | grep ledgerlake_view_rollout
$                                                         # gone, not 0
```

**`cmd/indexer` on `METRICS_ADDR` (default `:9100`), `GET /metrics`:**

```
ledgerlake_reorgs_detected_total{depth_bucket=}          counter
ledgerlake_rows_orphaned_total                           counter
ledgerlake_ingestion_lag_blocks                          gauge
ledgerlake_confidence_safe_height                        gauge
ledgerlake_confidence_finalized_height                   gauge
ledgerlake_ingestor_consecutive_failures                 gauge
```

`cmd/indexer` runs no HTTP server otherwise, so this listener is the only
way its metrics are scrapable. A bind failure there is logged loudly and
ingestion continues — instrumentation never gains the power to stop the
indexer. Reorg counters are incremented only *after* the transaction
commits, never inside it, so a rolled-back write is never counted. The two
confidence gauges are set at the end of every successful promotion pass
(see [Confidence tier promotion](#confidence-tier-promotion)) — they report
the node's own watermarks, not a row count, so they read `0` until the
promoter has run at least once.

`ledgerlake_ingestor_consecutive_failures` is `0` at steady state and
climbs by one on every chain head `processBlock` fails to fully ingest,
resetting to `0` the moment one succeeds — see [Limitations](#limitations)
#1 for the incident that motivated it. It answers a different question
than `ledgerlake_ingestion_lag_blocks`: lag climbs during any ordinary
backfill, healthy or not, while this gauge only moves when heads keep
failing outright, regardless of how wide the gap is. An alert on "greater
than 0 for 5 minutes" is the check a permanently wedged indexer needs and
lag alone cannot give — a wedge and a large but draining backlog both leave
lag elevated, but only a wedge leaves this nonzero.

`prometheus.yml` in the repo root scrapes both targets. The `:8080`
exposition above was captured from a running process; the `:9100` names come
from `internal/metrics` and its tests. `cmd/indexer`'s `:9100` listener was
up during the live Base run (see [Limitations](#limitations) #1), but was
not running when Prometheus itself was finally started (Task 17) — see
[Limitations](#limitations) #8 for what that run did and did not prove.

---

## Running it locally

Go 1.26.5+, Docker, and a Base mainnet RPC key.

```bash
cp .env.example .env      # then fill in BASE_WS_URL / BASE_HTTP_URL
./scripts/run_local.sh
```

`scripts/run_local.sh` brings up the supporting services from
`docker-compose.yml` (Postgres, plus Prometheus and Grafana — see
[Limitations](#limitations) #8), waits for Postgres to actually accept
connections by polling `pg_isready` rather than sleeping a guessed number of
seconds, runs `scripts/migrate.sh`, and prints the commands to start the
binaries. If a `ledgerlake-postgres` container already exists it reuses it
rather than letting compose create a rival under the same name.

It does **not** start the application. For local development both binaries
run on the host out of `go run`, which is how all development and testing
has actually been done, and the script says so rather than letting `docker
compose up` imply otherwise. A `Dockerfile` does exist at the repo root
now — added in Task 16, purely so `deploy/k3s/`'s manifests reference an
image that can actually be built — but nothing about local development uses
it; see `deploy/k3s/README.md`.

```bash
set -a; source .env; set +a

go run ./cmd/api        # :8080
go run ./cmd/indexer    # :9100 metrics; needs the RPC URLs
```

Missing configuration fails at startup, by name:

```console
$ go run ./cmd/indexer          # DATABASE_URL set, RPC URLs not
{"time":"…","level":"ERROR","msg":"indexer exited","err":"BASE_WS_URL is required"}
exit status 1
```

**Migrations.** `scripts/migrate.sh` discovers `migrations/*.up.sql` by glob
and applies them in sorted order, so a migration added later is picked up
without editing the script. Every migration is wrapped in `BEGIN`/`COMMIT`,
guarded with `IF NOT EXISTS` (or a transactional drop/add pair), and
followed by a **postcondition check that fails loudly if the guard silently
skipped work that still needed doing** — `IF NOT EXISTS` reporting success
over a table with the wrong shape is exactly how a migrated-looking database
turns out not to be one. Re-running is a clean no-op.

`-v ON_ERROR_STOP=1` is not optional, and `migrate.sh` always passes it:
without it `psql` exits 0 even when a migration failed and rolled back.

Both binaries verify the schema at startup and refuse to run against a
database missing a migration, naming the file to apply:

```
store: database schema is missing a required migration: this build needs
commit_log.operation to accept 'restore', which migration
003_commit_log_restore.up.sql provides. Apply the pending migrations in order:
    psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/003_commit_log_restore.up.sql
```

That check exists because the failure it replaces is much worse: a database
missing `003` indexes happily until the first reorg that re-adopts an
orphaned block, then halts with "reorg could not be persisted and cannot be
replayed" — pointing at the chain rather than at the migration nobody ran.

### Tests

```bash
export TEST_DATABASE_URL="postgres://ledger:ledger@localhost:5432/ledger?sslmode=disable"
go test -p 1 ./...
```

Most of the interesting tests need a real Postgres and skip cleanly when
`TEST_DATABASE_URL` is unset. Packages share one database and serialize on a
Postgres advisory lock (`internal/testdb`), so `-p 1` keeps the run readable
rather than having packages block each other.

---

## Configuration

All configuration is environment variables; the only config file in the repo
is `.env.example`.

**`cmd/indexer`**

| Variable | Required | Default | Notes |
|---|---|---|---|
| `DATABASE_URL` | yes | — | Postgres DSN |
| `BASE_WS_URL` | yes | — | WebSocket RPC |
| `BASE_HTTP_URL` | yes | — | HTTP RPC |
| `POOL_ADDRESS` | no | WETH/USDC 0.05% pool | `0xd0b5…f224` |
| `REORG_LOOKBACK` | no | `64` | Blocks of history retained for ancestor resolution |
| `METRICS_ADDR` | no | `:9100` | Prometheus listener |
| `PROMOTION_INTERVAL` | no | `1m` | How often to poll `safe`/`finalized` tags and advance confidence tiers |

**`cmd/api`**

| Variable | Required | Default |
|---|---|---|
| `DATABASE_URL` | yes | — |
| `HTTP_ADDR` | no | `:8080` |

**Why two RPC URLs.** HTTP is request/response and cannot push. Following
the chain means subscribing to `newHeads`, which needs the WebSocket. The
HTTP endpoint answers point queries: fetch block N, fetch a block's logs,
and — during a reorg — walk back by hash. Alchemy's free tier gives both a
`wss://` and an `https://` URL for Base mainnet in one key (Infura,
QuickNode and others work the same way).

**`Client.Logs` takes a block range but is only ever called with one block.**
Alchemy's free tier caps `eth_getLogs` at a 10-block range (error `-32600`).
The sole call site, `dispatchBlock` in `internal/chain/ingestor.go`, always
passes `fromBlock == toBlock`, and backfill loops per block rather than
requesting a range — so the indexer is free-tier-safe by construction, not
by an explicit check. That is fragile in one specific way: "optimizing"
backfill into a wide range query would work in testing and then fail on the
first gap wider than 10 blocks.

**`REORG_LOOKBACK` is the consequential knob.** It bounds how deep a reorg
can be before the pipeline halts rather than guessing. Base reorgs are
shallow — a handful of blocks — so 64 is generous headroom. Lowering it
trades that safety margin for less retained history per check; raising it
costs one `BlockByHash` round trip per extra step, only during an actual
reorg.

The indexer verifies it is talking to chain id 8453 against the live
connection at startup, which is why there is no `CHAIN_ID` variable: a check
against the node itself cannot be fooled by a stale config value.

**`PROMOTION_INTERVAL` is deliberately not aggressive.** Finality moves far
slower than heads — on Base the finalized tag typically lags the chain tip
by minutes — so polling it on every new head would be almost entirely
wasted RPC calls. A promotion pass is idempotent (see [Confidence tier
promotion](#confidence-tier-promotion)), so a shorter interval only costs
extra RPC calls and a longer one only delays how soon a row reaches its
true tier; neither changes correctness.

---

## Limitations

Stated plainly, because the claims above are only worth anything if this
section is honest.

1. **Run once against live Base mainnet — a smoke test, not a soak.** With
   real Alchemy credentials, `cmd/indexer` ran for ~100 seconds against Base
   and ingested 62 blocks, 6 Swap events, and 7 `commit_log` rows, with zero
   errors and zero warnings. `internal/chain.TestNew_Succeeds` passed
   (0.33s) for the first time in the project's history — the chain client
   genuinely connects over both WebSocket and HTTP.

   | Check | Result |
   |---|---|
   | `eth_chainId` | `0x2105` = 8453, matches `chain.BaseMainnetChainID` |
   | Block tags | `latest` 49694169, `safe` 49694144 (25 blocks behind), `finalized` 49693581 (588 blocks behind) — correctly ordered |
   | `POOL_ADDRESS` | confirmed actively trading on the live pool |
   | `SwapEventTopic` | matched a real log — never checked before; had been hardcoded from the event signature |
   | Swap log `data` | 320 hex chars = 5 × 32-byte words, as the decoder expects |
   | `commit_log` version chain | unbroken on production data: 1 (NULL parent, root) → 2 → 3 → 4 → 5 → 6 → 7 |
   | Price math (block 49694791) | `amount0=+93113684699098`, `amount1=-178317`, opposite signs as required; from-amounts and from-tick derivations both land near $1,915–1,919/WETH, confirming token ordering and ×10^12 scaling |

   No `cmd/api` request has ever been served from this data — see the note
   above the `curl` examples in [HTTP API](#http-api).

   **A longer run found a real defect, and it is fixed.** An unattended run
   (an accident — a background `kill` never reached the process) stayed up
   against live Base for four days. The first ~13.6 hours ingested cleanly:
   ~24,000 blocks, 2,379 append commits, zero crashes, zero corruption, and
   the confidence promoter advanced 3,424 `swap_events` all the way to
   `finalized` — the strongest evidence this project has that the pipeline
   holds up past a two-minute smoke test. It then wedged **permanently**: an
   HTTP 429 from the provider's rate limit was retried on the next chain
   head, about every two seconds, forever, because nothing backed off and
   nothing escalated a stall that looked identical to a healthy node on
   every metric that existed. The gap reached ~140,700 blocks before it was
   killed to stop burning quota. Built in response, all covered by tests
   against fakes and a real (non-Base) HTTP server — not re-run against live
   Base, since a rate-limited key would burn quota without proving anything
   a test cannot. `internal/chain.Client` now retries only HTTP 429/5xx with
   exponential backoff and full jitter, honoring context cancellation so
   shutdown stays prompt even mid-backoff, **bounded to 5 attempts per
   call**: a first version retried without limit, which fixed the incident
   but opened a narrower blind spot a review round caught — a single call
   whose failure never self-clears would hold `Ingestor.processBlock`
   blocked for the whole outage, freezing every metric and log line that
   only fires when it returns. Each call now gives up after its bounded
   budget and returns an error like any other; the next chain head starts a
   fresh budget, so a sustained outage is retried in short, backed-off
   bursts roughly once per head rather than either a thundering herd or a
   silent, unbounded hang. And `ledgerlake_ingestor_consecutive_failures`
   (see [Metrics](#metrics-two-processes-two-registries)) is a gauge that
   climbs on repeated failed heads and resets to zero the instant one
   succeeds — the signal `ledgerlake_ingestion_lag_blocks` alone could not
   give, because a real backlog draining and a permanent wedge both look
   like an elevated, non-zero lag. Backfill's own resumability — a failure
   partway through a gap must not force re-fetching the blocks that already
   succeeded — turned out to already be correct (the cursor advances
   per-block, not once per call); this run is what motivated writing the
   test that pins it down, not a code change to it.
2. **No real Base reorg has ever been observed by this code.** The
   ~100-second live run above saw none either — Base reorgs are shallow and
   infrequent, and a run that short gives one little chance to occur. Reorg
   handling is proven against a live Postgres with a scripted RPC fake,
   across crash recovery, competing forks, and an original-chain-wins
   re-adoption. That is a strong claim and a different one from "validated
   in production."
3. **`AS OF` is not `VERSION AS OF`.** It truncates the current canonical
   chain at a height. A row orphaned by a later reorg does not reappear. See
   the time-travel section — this is a schema-level limit, not a to-do.
4. **Replay is count-granular.** The invariant holds; per-row reconstruction
   from the log is impossible with this schema.
5. **Confidence tier promotion is now verified against a live Base node.**
   `internal/chain.ConfidencePromoter`, wired into `cmd/indexer` on its own
   `PROMOTION_INTERVAL` timer, advances `unsafe → safe → finalized` on
   `swap_events` and `blocks` from the connected node's own
   `"safe"`/`"finalized"` `eth_getBlockByNumber` tags — see [Confidence
   tier promotion](#confidence-tier-promotion) for the live numbers. The
   tier-boundary, monotonicity, canonical-only, and both-tables-agree
   guarantees are proven against a live Postgres with a scripted
   `TagFetcher`. Not observed live: a row actually reaching `finalized` —
   that tag lagged the tip by 588 blocks / ~20 minutes during the
   ~100-second run, longer than the run lasted — and the tag-unsupported
   fallback path (`ErrTagUnsupported`), which needs a node that lacks a
   tag.
6. **`view_output` is invalidated but never populated.** Reorg invalidation
   deletes overlapping windows in the reorg's own transaction. No refresh
   job writes windows, so `GET /views/{name}/output` returns `[]` in
   practice. The view math (rolling volume, spot price from `sqrtPriceX96`,
   1-minute OHLC) exists in `internal/views` and computes from `swap_events`
   on demand.
7. **`parent_version_id` is lineage, not concurrency control.** It is
   populated and walkable (see [Concurrency control](#concurrency-control)),
   but it does not detect or reject conflicting writers — there is exactly
   one writer, so nothing there to detect.
8. **Prometheus has now started here; Grafana still has not.** Task 17
   retried the image pulls that previously failed outright with a CDN `EOF`.
   `prom/prometheus:latest` pulled successfully (on the second attempt), and
   `docker compose up -d prometheus` then ran for real: `job=api`
   (`host.docker.internal:8080`, `cmd/api` running against the local
   Postgres holding real ingested data) reported `health: up`; `job=indexer`
   correctly reported `health: down` with a connection-refused error, since
   `cmd/indexer` was deliberately not started (it needs the rate-limited
   live Base RPC key). All eight of `grafana/dashboard.json`'s panel queries
   were then run individually against this live Prometheus via its HTTP
   query API and returned `status: "success"` — real proof the PromQL is
   valid, not just that the JSON parses. `grafana/grafana:latest` and a
   pinned `11.3.0` did not pull after roughly 35 attempts across both tags —
   every attempt failed on a different blob with the same CDN `EOF` schema
   pulls hit before, consistently enough (six in a row on the exact same
   blob digest at one point) that this reads as a real, current outage for
   that image specifically, not the flakiness that resolved itself for
   Prometheus. The container used for this run was stopped and removed
   afterward, per this task's own cleanup requirement; nothing was left
   running beyond the pre-existing `ledgerlake-postgres`. Net effect:
   `grafana/dashboard.json` (Task 17) is structurally valid and its queries
   are proven against a live Prometheus scraping this project's real
   metrics, but the dashboard itself has never been opened in an actual
   Grafana UI — no panel has ever been visually rendered.
9. **k3s manifests exist but have never been applied to a cluster.**
   `deploy/k3s/` (Task 16) has a Namespace, a migrations Job, and
   Deployments/Service for both binaries, plus a `Dockerfile` at the repo
   root — there was none before — so the manifests reference an image that
   can actually be built. `docker build` was verified locally (both
   binaries compiled, the resulting image ran and failed exactly as expected
   on missing config); see `deploy/k3s/README.md`'s Verification section.
   There is no k3s cluster, or any Kubernetes cluster, in the environment
   this was written in, so nothing has been applied, no Job has run against
   a real database, and no Deployment has ever reached Ready.
   `grafana/dashboard.json` (Task 17) exists now — see #8 for exactly what
   was and was not verified about it.
10. **Single pool, single chain, no auth, no pagination beyond the row cap.**
    All deliberate scope choices for a project meant to demonstrate the
    ledger semantics rather than operate a service.

---

## Where to look

The doc comments are the design document; they carry the reasoning, the
rejected alternatives, and in several cases the specific bug that motivated
the current shape.

| File | What it decides |
|---|---|
| `internal/store/time_travel.go` | Why `AS OF` cannot be `VERSION AS OF` with this schema |
| `internal/store/swap_events.go` | The four commit-log operations; why a restore is not an append |
| `internal/store/reorg_store.go` | Orphaning under a concurrent finalizer; why `ResumePoint` ≠ `MAX(block_number)` |
| `internal/chain/reorg.go` | Two-pointer ancestor walk, fetch-by-hash, the four sentinels |
| `internal/chain/retry.go` | Why only 429/5xx are retried, exponential backoff with full jitter, why the retry budget is bounded per call rather than per outage |
| `internal/chain/pipeline.go` | One transaction per head; why a `ReorgEvent` is once-only |
| `internal/store/promote.go` | Tier-boundary inclusivity; why the finalized `UPDATE` must run before the safe one |
| `internal/chain/promote.go` | Watermarks over a confirmation count; fail loudly on an unsupported tag |
| `internal/query/executor.go` | Why identifiers cannot be bind parameters, and what that forces |
| `internal/views/price.go` | `sqrtPriceX96` math; token ordering derived, not assumed |
| `internal/control/control_plane.go` | The rollout transition table and every gap in it |
| `migrations/` | Schema, with postcondition checks on every migration |
| `docs/superpowers/plans/2026-07-23-blockchain-ledgerlake.md` | The plan and its amended global invariants |
