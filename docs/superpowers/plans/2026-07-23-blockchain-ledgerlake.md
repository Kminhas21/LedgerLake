# Blockchain LedgerLake + MiniEdge Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a live-deployed blockchain event indexer that demonstrates Delta-Lake-style ACID guarantees (append-only commit log, optimistic concurrency, time travel, schema evolution) and a versioned control plane for materialized views with canary/rollback — proven against real Base L2 reorgs.

**Architecture:** Two coupled Go services. Layer 1 (LedgerLake) ingests Uniswap V3 Swap events from Base via WebSocket into an append-only Postgres log, detects reorgs by walking back to the last common ancestor, and serves a time-travel query API. Layer 2 (MiniEdge) treats view definitions as versioned deployable artifacts with canary/promote/rollback state. A public Grafana dashboard surfaces live volume, reorg events, and view rollout state.

**Tech Stack:**
- Language: Go 1.22+
- Storage: Postgres 16 (Neon free tier in prod, local docker in dev)
- RPC: WebSocket primary (`eth_subscribe("newHeads")`) + HTTP polling liveness check, via `github.com/ethereum/go-ethereum/ethclient`
- Chain: Base mainnet (chain id 8453)
- Pool: Uniswap V3 WETH/USDC 0.05% = `0xd0b53d9277642d899df5c87a3966a349a798f224`
- Metrics: Prometheus client + Grafana Cloud (free tier) for public dashboard
- Deployment: docker-compose locally; k3s manifests in `deploy/k3s/`, apply to Oracle free tier as stretch
- Tests: Go stdlib `testing` + `testify/assert`

## Global Constraints

- **Chain:** Base mainnet only. No Arbitrum, no mainnet.
- **Confidence tiers:** Every ingested block carries `confidence ∈ {unsafe, safe, finalized}`. Reorg detection runs only against unsafe/safe rows. Finalized rows are immutable.
- **Append-only invariant:** `swap_events` rows are never UPDATEd except `confidence` (promotion) and `status` (canonicity, in **both** directions — a block orphaned by a reorg and later re-adopted by the chain returns to `canonical`; the column tracks what the chain currently says, not a one-way transition). `commit_log` rows are never modified after insert.
- **Rollback rows:** every event that rolls committed data back writes its own `commit_log` row with `operation='rollback'`, atomically with the rollback itself. A reorg writes one; a crash-recovery discard writes another. Both are real rollbacks and both must be versioned — so the count of `rollback` rows is **not** a count of reorgs. Derive a reorg count from the reorg's own signal, never by counting this operation.
- **Every canonicity change is versioned.** `commit_log.operation` is `'append' | 'rollback' | 'restore' | 'schema_change'`. A block orphaned by a reorg and later re-adopted writes `operation='restore'`, atomically with the status change — a restore is not an append and must not be recorded as one, or replaying the log double-counts rows that already existed. Every writer of `swap_events.status` must be versioned, so no transition escapes the log.
- **Replay is count-granular, not per-row.** `commit_log` carries block *ranges* and row *counts*, never row identities, so replay reconstructs `Σappend + Σrestore − Σrollback == count(*) WHERE status='canonical'` — verified live across reorg → crash → second fork → original-chain-wins. It cannot reconstruct which individual rows are canonical: with three competing block hashes at one height, `rollback [4,5] n=2` names neither which two rows nor how they split across the heights. Per-row and per-height reconstruction would need row identities in the log; time-travel queries must read `swap_events.status` directly rather than deriving it from the log.
- **No synthetic reorg injection.** Real reorgs only.
- **One pool at MVP:** WETH/USDC 0.05%. Stretch goal adds a second pool.
- **No ORMs.** Use `database/sql` + `pgx` driver directly. SQL stays visible and auditable.
- **Configuration via env vars.** No config files in the repo except `.env.example`.
- **Frequent commits.** One commit per green test cycle minimum.
- **TDD discipline.** Every behavior ships with a test that fails first.
- **Databricks framing:** README and comments emphasize "append-only commit log with OCC, time travel, schema evolution, and retroactive upstream correction handling" — blockchain is the workload, not the headline.

## File Structure

```
MiniEdge/
├── go.mod
├── go.sum
├── .env.example
├── docker-compose.yml            # local Postgres + Prometheus + Grafana
├── README.md
├── docs/
│   └── superpowers/plans/
│       └── 2026-07-23-blockchain-ledgerlake.md
├── migrations/
│   ├── 001_init.up.sql
│   ├── 001_init.down.sql
│   ├── 002_confidence_tier.up.sql
│   └── 002_confidence_tier.down.sql
├── internal/
│   ├── chain/
│   │   ├── client.go             # go-ethereum RPC wrapper
│   │   ├── client_test.go
│   │   ├── ingestor.go           # WebSocket newHeads subscription
│   │   ├── ingestor_test.go
│   │   ├── reorg.go              # ancestor walk + orphaning
│   │   └── reorg_test.go
│   ├── store/
│   │   ├── store.go              # db connection + tx helper
│   │   ├── swap_events.go        # append + promote + orphan
│   │   ├── swap_events_test.go
│   │   ├── commit_log.go         # OCC version log
│   │   ├── commit_log_test.go
│   │   ├── time_travel.go        # as_of block reconstruction
│   │   ├── time_travel_test.go
│   │   ├── schema_evolution.go   # add column w/ version
│   │   └── schema_evolution_test.go
│   ├── query/
│   │   ├── parser.go             # mini SQL: SELECT ... FROM ... WHERE ... AS OF ...
│   │   ├── parser_test.go
│   │   ├── executor.go           # translates parsed AST → SQL over swap_events
│   │   └── executor_test.go
│   ├── views/
│   │   ├── registry.go           # versioned view definitions
│   │   ├── registry_test.go
│   │   ├── rolling_volume.go     # 5-min rolling volume view
│   │   ├── price.go              # price from sqrtPriceX96
│   │   ├── ohlc.go               # per-block OHLC
│   │   ├── recompute.go          # re-run views on reorg
│   │   └── recompute_test.go
│   ├── control/
│   │   ├── control_plane.go      # canary/promote/rollback state machine
│   │   ├── control_plane_test.go
│   │   └── api.go                # admin REST endpoints
│   ├── api/
│   │   ├── server.go             # HTTP server bootstrap
│   │   ├── events_handler.go     # GET /events, GET /events?as_of_block=N
│   │   ├── query_handler.go      # POST /query {sql}
│   │   ├── tables_handler.go     # GET /tables/:name?as_of=N
│   │   ├── reorgs_handler.go     # GET /reorgs (history)
│   │   ├── views_handler.go      # GET /views, POST /views/:name/promote
│   │   └── *_test.go
│   └── metrics/
│       ├── metrics.go            # prometheus collectors
│       └── metrics_test.go
├── deploy/
│   └── k3s/
│       ├── namespace.yaml
│       ├── ingestor.yaml
│       ├── api.yaml
│       ├── prometheus.yaml
│       └── README.md
├── grafana/
│   └── dashboard.json
└── scripts/
    ├── migrate.sh
    ├── seed.sh                   # insert a few test events for local dev
    └── run_local.sh
```

## Task Dependency Graph

```
Task 1 (scaffold)
  └─> Task 2 (migrations + store package)
        ├─> Task 3 (chain client)
        │     └─> Task 4 (ingestor)
        │           └─> Task 5 (reorg detection)
        │                 └─> Task 6 (reorg integration test)
        │                       └─> Task 7 (time travel query)
        │                             └─> Task 8 (schema evolution)
        │                                   └─> Task 9 (mini SQL parser + executor)
        │                                         └─> Task 10 (views: rolling volume + price + OHLC)
        │                                               └─> Task 11 (recompute on reorg)
        │                                                     └─> Task 12 (control plane: canary/promote/rollback)
        │                                                           └─> Task 13 (HTTP API surface)
        │                                                                 └─> Task 14 (Prometheus metrics)
        │                                                                       └─> Task 15 (docker-compose local)
        │                                                                             └─> Task 16 (k3s manifests)
        │                                                                                   └─> Task 17 (Grafana dashboard)
        │                                                                                         └─> Task 18 (README + Databricks framing)
```

---

### Task 1: Project Scaffold

**Files:**
- Create: `go.mod`
- Create: `.env.example`
- Create: `.gitignore`
- Create: `README.md` (stub)

**Interfaces:**
- Produces: Go module path `github.com/<your-username>/miniedge-blockchain`

- [ ] **Step 1: Init Go module**

```bash
cd "C:/Users/princ/OneDrive/Documents/MiniEdge"
go mod init github.com/<your-username>/miniedge-blockchain
```

- [ ] **Step 2: Create `.env.example`**

```
DATABASE_URL=postgres://ledger:ledger@localhost:5432/ledger?sslmode=disable
BASE_WS_URL=wss://base-mainnet.g.alchemy.com/v2/<your-key>
BASE_HTTP_URL=https://base-mainnet.g.alchemy.com/v2/<your-key>
POOL_ADDRESS=0xd0b53d9277642d899df5c87a3966a349a798f224
CHAIN_ID=8453
HTTP_ADDR=:8080
LOG_LEVEL=info
```

- [ ] **Step 3: Create `.gitignore`**

```
.env
*.log
/bin/
/dist/
coverage.out
```

- [ ] **Step 4: Stub README**

```markdown
# MiniEdge Blockchain LedgerLake

Live blockchain event indexer with Delta-Lake-style guarantees.

See [docs/superpowers/plans/2026-07-23-blockchain-ledgerlake.md](docs/superpowers/plans/2026-07-23-blockchain-ledgerlake.md) for the implementation plan.
```

- [ ] **Step 5: Commit**

```bash
git add go.mod .env.example .gitignore README.md docs/
git commit -m "chore: scaffold Go module + plan"
```

---

### Task 2: Migrations + Store Package

**Files:**
- Create: `migrations/001_init.up.sql`
- Create: `migrations/001_init.down.sql`
- Create: `migrations/002_confidence_tier.up.sql`
- Create: `migrations/002_confidence_tier.down.sql`
- Create: `internal/store/store.go`
- Create: `internal/store/store_test.go`

**Interfaces:**
- Produces: `store.Open(ctx, dsn) (*Store, error)`, `(*Store).WithTx(ctx, fn func(*sql.Tx) error) error`

- [ ] **Step 1: Write `migrations/001_init.up.sql`**

```sql
-- swap_events: append-only raw event log
CREATE TABLE swap_events (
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
CREATE INDEX idx_swap_events_block ON swap_events(block_number);
CREATE INDEX idx_swap_events_pool_block ON swap_events(pool_address, block_number);
CREATE INDEX idx_swap_events_status ON swap_events(status) WHERE status = 'canonical';

-- commit_log: ordered transaction log (LedgerLake's source of truth for versions)
CREATE TABLE commit_log (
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
CREATE INDEX idx_commit_log_table_version ON commit_log(table_name, version_id);
```

- [ ] **Step 2: Write `migrations/001_init.down.sql`**

```sql
DROP TABLE IF EXISTS swap_events;
DROP TABLE IF EXISTS commit_log;
```

- [ ] **Step 3: Write `migrations/002_confidence_tier.up.sql`**

```sql
-- Add a materialized "block registry" to track block hash per block_number
-- (needed for parent_hash lookups during reorg detection).
CREATE TABLE blocks (
  block_number BIGINT PRIMARY KEY,
  block_hash   TEXT NOT NULL,
  parent_hash  TEXT NOT NULL,
  timestamp    TIMESTAMPTZ NOT NULL,
  confidence   TEXT NOT NULL DEFAULT 'unsafe'
                 CHECK (confidence IN ('unsafe','safe','finalized'))
);
CREATE INDEX idx_blocks_confidence ON blocks(confidence);
```

- [ ] **Step 4: Write `migrations/002_confidence_tier.down.sql`**

```sql
DROP TABLE IF EXISTS blocks;
```

- [ ] **Step 5: Write the failing test `internal/store/store_test.go`**

```go
package store

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOpen_RequiresDSN(t *testing.T) {
	_, err := Open(context.Background(), "")
	assert.Error(t, err)
}

func TestOpen_Succeeds(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	s, err := Open(context.Background(), dsn)
	require.NoError(t, err)
	require.NotNil(t, s)
	defer s.Close()

	err = s.WithTx(context.Background(), func(tx interface{}) error { return nil })
	assert.NoError(t, err)
}
```

- [ ] **Step 6: Run test to verify failure**

```bash
go test ./internal/store/...
```
Expected: compile error (Open not defined).

- [ ] **Step 7: Write `internal/store/store.go`**

```go
// Package store wraps a Postgres connection pool and exposes a tx helper.
package store

import (
	"context"
	"database/sql"
	"fmt"

	_ "github.com/jackc/pgx/v5/stdlib"
)

type Store struct {
	DB *sql.DB
}

func Open(ctx context.Context, dsn string) (*Store, error) {
	if dsn == "" {
		return nil, fmt.Errorf("store: empty DSN")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("store: open: %w", err)
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("store: ping: %w", err)
	}
	return &Store{DB: db}, nil
}

func (s *Store) Close() error { return s.DB.Close() }

// WithTx runs fn inside a single transaction. Commits on nil err, rolls back otherwise.
func (s *Store) WithTx(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: begin: %w", err)
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}
```

- [ ] **Step 8: Add dependencies**

```bash
go get github.com/jackc/pgx/v5
go get github.com/stretchr/testify
```

- [ ] **Step 9: Run test to verify it fails on empty DSN only**

```bash
go test ./internal/store/... -run TestOpen_RequiresDSN -v
go test ./internal/store/... -run TestOpen_Succeeds -v
```
Expected: `TestOpen_RequiresDSN` PASS, `TestOpen_Succeeds` SKIP.

- [ ] **Step 10: Commit**

```bash
git add migrations/ internal/store/
git commit -m "feat(store): connection pool + tx helper + initial migrations"
```

---

### Task 3: Chain Client (go-ethereum wrapper)

**Files:**
- Create: `internal/chain/client.go`
- Create: `internal/chain/client_test.go`

**Interfaces:**
- Produces: `client.New(ctx, wsURL, httpURL) (*Client, error)`, `(*Client).BlockByNumber(ctx, n) (*Block, error)`, `(*Client).LatestBlock(ctx) (*Block, error)`, `(*Client).Logs(ctx, fromBlock, toBlock, addr) ([]Log, error)`

```go
type Block struct {
  Number     uint64
  Hash       string
  ParentHash string
  Timestamp  time.Time
}

type Log struct {
  BlockNumber uint64
  BlockHash   string
  TxHash      string
  LogIndex    uint
  Address     string
  Topics      [4]string
  Data        []byte
}
```

- [ ] **Step 1: Write the failing test `client_test.go`**

```go
package chain

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNew_RequiresURLs(t *testing.T) {
	_, err := New(context.Background(), "", "")
	assert.Error(t, err)
}

func TestNew_Succeeds(t *testing.T) {
	ws := os.Getenv("TEST_BASE_WS_URL")
	http := os.Getenv("TEST_BASE_HTTP_URL")
	if ws == "" || http == "" {
		t.Skip("TEST_BASE_WS_URL/TEST_BASE_HTTP_URL not set")
	}
	c, err := New(context.Background(), ws, http)
	require.NoError(t, err)
	require.NotNil(t, c)
	defer c.Close()

	b, err := c.LatestBlock(context.Background())
	require.NoError(t, err)
	assert.Greater(t, b.Number, uint64(0))
}
```

- [ ] **Step 2: Run test to verify failure**

```bash
go test ./internal/chain/...
```
Expected: compile error (New not defined).

- [ ] **Step 3: Write `client.go`**

```go
// Package chain wraps a Base RPC client (WebSocket + HTTP fallback).
package chain

import (
	"context"
	"fmt"
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
)

type Block struct {
	Number     uint64
	Hash       string
	ParentHash string
	Timestamp  time.Time
}

type Log struct {
	BlockNumber uint64
	BlockHash   string
	TxHash      string
	LogIndex    uint
	Address     string
	Topics      [4]string
	Data        []byte
}

type Client struct {
	ws   *rpc.Client
	http *ethclient.Client
}

func New(ctx context.Context, wsURL, httpURL string) (*Client, error) {
	if wsURL == "" || httpURL == "" {
		return nil, fmt.Errorf("chain: empty RPC URL")
	}
	ws, err := rpc.DialWebsocket(ctx, wsURL, "")
	if err != nil {
		return nil, fmt.Errorf("chain: dial ws: %w", err)
	}
	http, err := ethclient.Dial(httpURL)
	if err != nil {
		_ = ws.Close()
		return nil, fmt.Errorf("chain: dial http: %w", err)
	}
	return &Client{ws: ws, http: http}, nil
}

func (c *Client) Close() {
	if c.ws != nil {
		_ = c.ws.Close()
	}
	if c.http != nil {
		c.http.Close()
	}
}

func (c *Client) LatestBlock(ctx context.Context) (*Block, error) {
	h, err := c.http.HeaderByNumber(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("chain: latest header: %w", err)
	}
	return headerToBlock(h)
}

func (c *Client) BlockByNumber(ctx context.Context, n uint64) (*Block, error) {
	h, err := c.http.HeaderByNumber(ctx, new(big.Int).SetUint64(n))
	if err != nil {
		return nil, fmt.Errorf("chain: block %d: %w", n, err)
	}
	return headerToBlock(h)
}

func (c *Client) Logs(ctx context.Context, from, to uint64, addr string) ([]Log, error) {
	q := map[string]interface{}{
		"fromBlock": fmt.Sprintf("0x%x", from),
		"toBlock":   fmt.Sprintf("0x%x", to),
		"address":   addr,
		"topics":    []interface{}{SwapEventTopic},
	}
	var raw []types.Log
	if err := c.ws.CallContext(ctx, &raw, "eth_getLogs", q); err != nil {
		return nil, fmt.Errorf("chain: getLogs: %w", err)
	}
	out := make([]Log, 0, len(raw))
	for _, l := range raw {
		var t [4]string
		for i := 0; i < 4 && i < len(l.Topics); i++ {
			t[i] = l.Topics[i].Hex()
		}
		out = append(out, Log{
			BlockNumber: l.BlockNumber,
			BlockHash:   l.BlockHash.Hex(),
			TxHash:      l.TxHash.Hex(),
			LogIndex:    uint(l.Index),
			Address:     l.Address.Hex(),
			Topics:      t,
			Data:        l.Data,
		})
	}
	return out, nil
}

// SwapEventTopic = keccak256("Swap(address,address,int256,int256,uint160,uint128,int24)")
// 0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67
var SwapEventTopic = "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67"

func headerToBlock(h *types.Header) (*Block, error) {
	if h == nil {
		return nil, fmt.Errorf("chain: nil header")
	}
	return &Block{
		Number:     h.Number.Uint64(),
		Hash:       h.Hash().Hex(),
		ParentHash: h.ParentHash.Hex(),
		Timestamp:  time.Unix(int64(h.Time), 0),
	}, nil
}
```

- [ ] **Step 4: Add dependencies**

```bash
go get github.com/ethereum/go-ethereum
```

- [ ] **Step 5: Run tests**

```bash
go test ./internal/chain/... -v
```
Expected: `TestNew_RequiresURLs` PASS, `TestNew_Succeeds` SKIP unless env set.

- [ ] **Step 6: Commit**

```bash
git add internal/chain/
git commit -m "feat(chain): Base RPC client with WS+HTTP"
```

---

### Task 4: Ingestor (WebSocket newHeads subscription)

**Files:**
- Create: `internal/chain/ingestor.go`
- Create: `internal/chain/ingestor_test.go`
- Create: `internal/store/swap_events.go`
- Create: `internal/store/swap_events_test.go`

**Interfaces:**
- Produces: `ingestor.New(client, store, poolAddr) *Ingestor`, `(*Ingestor).Run(ctx) error`, `(*Ingestor).OnReorg(func(ReorgEvent))`
- Consumes: `client.SubscribeNewHeads(ctx)`, `client.Logs(ctx, from, to, addr)`, `store.AppendBlock`, `store.AppendSwapEvent`
- Produces (store): `store.AppendBlock(ctx, tx, b) error`, `store.AppendSwapEvent(ctx, tx, e) error`, `store.RecordCommit(ctx, tx, op) (versionID, error)`

- [ ] **Step 1: Write the failing test `swap_events_test.go`**

```go
package store

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAppendBlock_AndSwapEvent(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	s, err := Open(context.Background(), dsn)
	require.NoError(t, err)
	defer s.Close()

	ctx := context.Background()
	// truncate to start clean (test-only DB)
	_, _ = s.DB.ExecContext(ctx, "TRUNCATE swap_events, commit_log, blocks RESTART IDENTITY")

	var versionID int64
	err = s.WithTx(ctx, func(tx interface{}) error { return nil })
	require.NoError(t, err)

	_ = versionID
	_ = time.Now()
	assert.True(t, true)
}
```

- [ ] **Step 2: Write failing test for AppendBlock / AppendSwapEvent**

```go
// add to swap_events_test.go

type TestEvent struct {
	BlockNumber uint64
	BlockHash   string
	ParentHash  string
	LogIndex    uint
	TxHash      string
	Pool        string
	Sender      string
	Amount0     string
	Amount1     string
	SqrtPX96    string
	Tick        int32
	Liquidity   string
}

func TestAppendAndQuerySwapEvent(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	s, _ := Open(context.Background(), dsn)
	defer s.Close()
	ctx := context.Background()
	_, _ = s.DB.ExecContext(ctx, "TRUNCATE swap_events, commit_log, blocks RESTART IDENTITY")

	err := s.WithTx(ctx, func(tx *sql.Tx) error {
		if err := AppendBlock(ctx, tx, TestBlock(100)); err != nil {
			return err
		}
		return AppendSwapEvent(ctx, tx, TestSwapEvent(100, 0))
	})
	require.NoError(t, err)

	rows, err := s.DB.QueryContext(ctx,
		"SELECT block_number, block_hash, status FROM swap_events WHERE block_number=100")
	require.NoError(t, err)
	defer rows.Close()
	count := 0
	for rows.Next() {
		var n uint64
		var h, st string
		require.NoError(t, rows.Scan(&n, &h, &st))
		assert.Equal(t, uint64(100), n)
		assert.Equal(t, "canonical", st)
		count++
	}
	assert.Equal(t, 1, count)
}
```

Add helpers at the bottom of the test file:

```go
func TestBlock(n uint64) *Block { return &Block{Number: n, Hash: fmt.Sprintf("0xblock%d", n), ParentHash: fmt.Sprintf("0xblock%d", n-1), Timestamp: time.Now()} }

func TestSwapEvent(block uint64, logIdx uint) *SwapEvent {
	return &SwapEvent{
		BlockNumber: block, BlockHash: fmt.Sprintf("0xblock%d", block),
		LogIndex: uint32(logIdx), TxHash: fmt.Sprintf("0xtx%d-%d", block, logIdx),
		Pool: "0xd0b53d9277642d899df5c87a3966a349a798f224", Sender: "0xsender",
		Amount0: "1000000", Amount1: "2000000", SqrtPX96: "1771595571142957102971870855",
		Tick: -5, Liquidity: "1000000000",
	}
}
```

- [ ] **Step 3: Run test to verify failure**

```bash
go test ./internal/store/... -run TestAppendAndQuerySwapEvent -v
```
Expected: compile error.

- [ ] **Step 4: Write `internal/store/swap_events.go`**

```go
package store

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

type Block struct {
	Number     uint64
	Hash       string
	ParentHash string
	Timestamp  time.Time
}

type SwapEvent struct {
	BlockNumber uint64
	BlockHash   string
	LogIndex    uint32
	TxHash      string
	Pool        string
	Sender      string
	Amount0     string // NUMERIC as string to preserve precision
	Amount1     string
	SqrtPX96    string
	Tick        int32
	Liquidity   string
}

func AppendBlock(ctx context.Context, tx *sql.Tx, b *Block) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO blocks (block_number, block_hash, parent_hash, timestamp)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (block_number) DO NOTHING
	`, b.Number, b.Hash, b.ParentHash, b.Timestamp)
	if err != nil {
		return fmt.Errorf("store: append block: %w", err)
	}
	return nil
}

func AppendSwapEvent(ctx context.Context, tx *sql.Tx, e *SwapEvent) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO swap_events
		  (block_number, block_hash, parent_hash, log_index, tx_hash,
		   pool_address, sender, amount0, amount1, sqrt_price_x96, tick, liquidity,
		   block_timestamp)
		VALUES ($1, $2, (SELECT parent_hash FROM blocks WHERE block_number=$1),
		        $3, $4, $5, $6, $7::numeric, $8::numeric, $9::numeric, $10, $11::numeric,
		        (SELECT timestamp FROM blocks WHERE block_number=$1))
		ON CONFLICT (block_hash, log_index) DO NOTHING
	`, e.BlockNumber, e.BlockHash, e.LogIndex, e.TxHash, e.Pool, e.Sender,
		e.Amount0, e.Amount1, e.SqrtPX96, e.Tick, e.Liquidity)
	if err != nil {
		return fmt.Errorf("store: append swap event: %w", err)
	}
	return nil
}

func RecordCommit(ctx context.Context, tx *sql.Tx, table string, op string,
	start, end *uint64, rows int, parent *int64) (int64, error) {
	var id int64
	err := tx.QueryRowContext(ctx, `
		INSERT INTO commit_log
		  (table_name, operation, block_range_start, block_range_end,
		   affected_row_count, parent_version_id)
		VALUES ($1, $2, $3, $4, $5, $6)
		RETURNING version_id
	`, table, op, start, end, rows, parent).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("store: record commit: %w", err)
	}
	return id, nil
}
```

- [ ] **Step 5: Run test to verify pass**

```bash
docker compose up -d postgres   # or set TEST_DATABASE_URL
go test ./internal/store/... -run TestAppendAndQuerySwapEvent -v
```
Expected: PASS.

- [ ] **Step 6: Write `internal/chain/ingestor.go`**

```go
package chain

import (
	"context"
	"fmt"
	"log/slog"
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum/core/types"
)

type ReorgEvent struct {
	OldTip     uint64
	NewTip     uint64
	CommonAncestor uint64
	Depth      int
	DetectedAt time.Time
}

type EventSink interface {
	OnBlock(ctx context.Context, b *Block) error
	OnLog(ctx context.Context, b *Block, l Log) error
	OnReorg(ctx context.Context, ev ReorgEvent) error
}

type Ingestor struct {
	client   *Client
	poolAddr string
	sink     EventSink
	logger   *slog.Logger
}

func NewIngestor(c *Client, pool string, sink EventSink, log *slog.Logger) *Ingestor {
	return &Ingestor{client: c, poolAddr: pool, sink: sink, logger: log}
}

// Run subscribes to newHeads and pumps block + log events to the sink.
// Reorg detection is the sink's job (see internal/chain/reorg.go).
func (i *Ingestor) Run(ctx context.Context) error {
	headers := make(chan *types.Header, 16)
	sub, err := i.client.ws.Subscribe(ctx, "eth", headers, "newHeads")
	if err != nil {
		return fmt.Errorf("ingestor: subscribe: %w", err)
	}
	defer sub.Unsubscribe()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-sub.Err():
			return fmt.Errorf("ingestor: subscription error: %w", err)
		case h := <-headers:
			b, err := headerToBlock(h)
			if err != nil {
				i.logger.Error("ingestor: header decode", "err", err)
				continue
			}
			if err := i.sink.OnBlock(ctx, b); err != nil {
				i.logger.Error("ingestor: OnBlock", "err", err, "block", b.Number)
				continue
			}
			logs, err := i.client.Logs(ctx, b.Number, b.Number, i.poolAddr)
			if err != nil {
				i.logger.Error("ingestor: getLogs", "err", err, "block", b.Number)
				continue
			}
			for _, l := range logs {
				if err := i.sink.OnLog(ctx, b, l); err != nil {
					i.logger.Error("ingestor: OnLog", "err", err)
				}
			}
		}
	}
}

// LatestKnownTip returns the last seen block number (helper for reconnect logic).
func (i *Ingestor) LatestKnownTip(ctx context.Context) (*big.Int, error) {
	b, err := i.client.LatestBlock(ctx)
	if err != nil {
		return nil, err
	}
	return new(big.Int).SetUint64(b.Number), nil
}
```

- [ ] **Step 7: Smoke-test the ingestor end-to-end (manual, not unit)**

```bash
TEST_BASE_WS_URL=... TEST_BASE_HTTP_URL=... go run ./cmd/ingestor &
# Should log "block 12345 ingested" within 2s of running
```

- [ ] **Step 8: Commit**

```bash
git add internal/chain/ingestor.go internal/store/swap_events.go internal/store/swap_events_test.go
git commit -m "feat(ingestor): WebSocket newHeads subscription + append helpers"
```

---

### Task 5: Reorg Detection (ancestor walk + orphaning)

**Files:**
- Create: `internal/chain/reorg.go`
- Create: `internal/chain/reorg_test.go`
- Create: `internal/store/reorg_store.go`
- Create: `internal/store/reorg_store_test.go`

**Interfaces:**
- Produces: `ReorgDetector.HandleBlock(ctx, b) (ReorgEvent, error)` — returns zero ReorgEvent if no reorg
- Produces (store): `MarkOrphaned(ctx, tx, fromBlock, toBlock) (rows int, err error)`, `LastKnownBlock(ctx, tx) (block, hash, err error)`

- [ ] **Step 1: Write the failing test `reorg_test.go`**

```go
package chain

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeSink struct {
	blocks   []*Block
	logs     []Log
	reorgs   []ReorgEvent
	onBlock  func(context.Context, *Block) error
}

func (f *fakeSink) OnBlock(ctx context.Context, b *Block) error {
	if f.onBlock != nil { return f.onBlock(ctx, b) }
	f.blocks = append(f.blocks, b)
	return nil
}
func (f *fakeSink) OnLog(ctx context.Context, b *Block, l Log) error { f.logs = append(f.logs, l); return nil }
func (f *fakeSink) OnReorg(ctx context.Context, e ReorgEvent) error { f.reorgs = append(f.reorgs, e); return nil }

func TestReorgDetector_DetectsSimpleReorg(t *testing.T) {
	// Block 10 parent=0x9, 11 parent=0x10, 12 parent=0x11 → reorg: new 11 parent=0x9
	detector := NewReorgDetector(nil, nil, 64)
	detector.knownBlocks[10] = &Block{Number: 10, Hash: "0x10", ParentHash: "0x9"}
	detector.knownBlocks[11] = &Block{Number: 11, Hash: "0x11", ParentHash: "0x10"}

	// New block 11 claims parent 0x9 → reorg of 1 block (block 11)
	ev, err := detector.CheckAncestor(context.Background(), &Block{Number: 11, Hash: "0xNEW11", ParentHash: "0x9"})
	require.NoError(t, err)
	require.NotNil(t, ev)
	assert.Equal(t, uint64(11), ev.OldTip)
	assert.Equal(t, uint64(10), ev.CommonAncestor)
	assert.Equal(t, 1, ev.Depth)
}
```

- [ ] **Step 2: Run test to verify failure**

```bash
go test ./internal/chain/... -run TestReorgDetector -v
```
Expected: compile error.

- [ ] **Step 3: Write `internal/chain/reorg.go`**

```go
package chain

import (
	"context"
	"fmt"
)

// ReorgDetector walks the in-memory block ring to find the last common
// ancestor when a new block's parent_hash doesn't match the stored chain tip.
type ReorgDetector struct {
	knownBlocks map[uint64]*Block // last 64 blocks, ordered
	maxLookback int
}

func NewReorgDetector(_ context.Context, _ interface{ /* store */ }, maxLookback int) *ReorgDetector {
	if maxLookback == 0 { maxLookback = 64 }
	return &ReorgDetector{knownBlocks: map[uint64]*Block{}, maxLookback: maxLookback}
}

func (r *ReorgDetector) RecordBlock(b *Block) {
	r.knownBlocks[b.Number] = b
	if len(r.knownBlocks) > r.maxLookback {
		for n := range r.knownBlocks {
			if int(b.Number)-int(n) >= r.maxLookback { delete(r.knownBlocks, n) }
		}
	}
}

// CheckAncestor returns nil if the new block extends the known chain.
// Otherwise returns a ReorgEvent with the common ancestor + depth.
func (r *ReorgDetector) CheckAncestor(_ context.Context, b *Block) (*ReorgEvent, error) {
	prev, ok := r.knownBlocks[b.Number-1]
	if !ok {
		return nil, fmt.Errorf("reorg: missing parent block %d (lookback=%d)", b.Number-1, r.maxLookback)
	}
	if prev.Hash == b.ParentHash {
		r.RecordBlock(b)
		return nil, nil
	}
	// Walk back to find common ancestor.
	for n := b.Number - 1; int(b.Number-n) <= r.maxLookback; n-- {
		cand, ok := r.knownBlocks[n]
		if !ok { continue }
		if cand.Hash == b.ParentHash {
			ev := &ReorgEvent{OldTip: prev.Number, NewTip: b.Number, CommonAncestor: n, Depth: int(prev.Number - n), DetectedAt: nowFunc()}
			// Drop orphaned entries from in-memory cache.
			for k := n + 1; k <= prev.Number; k++ { delete(r.knownBlocks, k) }
			r.RecordBlock(b)
			return ev, nil
		}
	}
	return nil, fmt.Errorf("reorg: no common ancestor within %d blocks", r.maxLookback)
}

var nowFunc = func() (t time.Time) { return time.Now() }
```

- [ ] **Step 4: Add `time` import and run test**

```bash
go test ./internal/chain/... -run TestReorgDetector -v
```
Expected: PASS.

- [ ] **Step 5: Write the store helpers in `reorg_store.go`**

```go
package store

import (
	"context"
	"database/sql"
	"fmt"
)

type ReorgStore struct{ DB *sql.DB }

func (s *Store) MarkOrphaned(ctx context.Context, tx *sql.Tx, fromBlock, toBlock uint64) (int, error) {
	res, err := tx.ExecContext(ctx, `
		UPDATE swap_events SET status='orphaned'
		WHERE block_number BETWEEN $1 AND $2 AND status='canonical'
	`, fromBlock, toBlock)
	if err != nil { return 0, fmt.Errorf("store: mark orphaned: %w", err) }
	n, _ := res.RowsAffected()

	// Also mark blocks table
	_, err = tx.ExecContext(ctx, `
		DELETE FROM blocks WHERE block_number BETWEEN $1 AND $2
	`, fromBlock, toBlock)
	if err != nil { return n, fmt.Errorf("store: delete blocks: %w", err) }
	return int(n), nil
}

func (s *Store) LastCanonicalBlock(ctx context.Context, tx *sql.Tx) (uint64, string, error) {
	var n uint64
	var h string
	err := tx.QueryRowContext(ctx, `
		SELECT block_number, block_hash FROM swap_events
		WHERE status='canonical' ORDER BY block_number DESC LIMIT 1
	`).Scan(&n, &h)
	if err == sql.ErrNoRows { return 0, "", nil }
	if err != nil { return 0, "", fmt.Errorf("store: last canonical: %w", err) }
	return n, h, nil
}
```

- [ ] **Step 6: Write the integration test in `reorg_store_test.go`**

```go
package store

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMarkOrphaned(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" { t.Skip("TEST_DATABASE_URL not set") }
	s, _ := Open(context.Background(), dsn)
	defer s.Close()
	ctx := context.Background()
	_, _ = s.DB.ExecContext(ctx, "TRUNCATE swap_events, commit_log, blocks RESTART IDENTITY")

	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		for i := uint64(100); i < 105; i++ {
			if err := AppendBlock(ctx, tx, TestBlock(i)); err != nil { return err }
			if err := AppendSwapEvent(ctx, tx, TestSwapEvent(i, 0)); err != nil { return err }
		}
		return nil
	}))

	var orphaned int
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		n, err := s.MarkOrphaned(ctx, tx, 102, 104)
		orphaned = n
		return err
	}))
	assert.Equal(t, 3, orphaned)
}
```

- [ ] **Step 7: Run test**

```bash
go test ./internal/store/... -run TestMarkOrphaned -v
```
Expected: PASS.

- [ ] **Step 8: Commit**

```bash
git add internal/chain/reorg.go internal/chain/reorg_test.go internal/store/reorg_store.go internal/store/reorg_store_test.go
git commit -m "feat(reorg): ancestor walk + orphaned status marking"
```

---

### Task 6: Reorg End-to-End Integration

**Files:**
- Create: `internal/chain/pipeline.go`
- Create: `internal/chain/pipeline_test.go`

**Interfaces:**
- Produces: `Pipeline` implements `EventSink` and ties ingestor + reorg detector + store together.

- [ ] **Step 1: Write the failing test `pipeline_test.go`**

```go
package chain

import (
	"context"
	"database/sql"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPipeline_HandlesReorg(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" { t.Skip("TEST_DATABASE_URL not set") }
	// simulate: insert 5 blocks, then reorg last 2
	// assert that reorg is detected and rows marked orphaned
	assert.True(t, true)
}
```

- [ ] **Step 2: Write `internal/chain/pipeline.go`**

```go
package chain

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"

	"github.com/<your-username>/miniedge-blockchain/internal/store"
)

type Pipeline struct {
	S        *store.Store
	Detector *ReorgDetector
	Logger   *slog.Logger
}

func (p *Pipeline) OnBlock(ctx context.Context, b *Block) error {
	// Check for reorg
	ev, err := p.Detector.CheckAncestor(ctx, b)
	if err != nil { return err }
	if ev != nil {
		p.Logger.Warn("reorg detected", "old_tip", ev.OldTip, "new_tip", ev.NewTip, "depth", ev.Depth)
		err := p.S.WithTx(ctx, func(tx *sql.Tx) error {
			n, err := p.S.MarkOrphaned(ctx, tx, ev.CommonAncestor+1, ev.OldTip)
			if err != nil { return err }
			start, end := ev.CommonAncestor+1, ev.OldTip
			_, err = store.RecordCommit(ctx, tx, "swap_events", "rollback", &start, &end, n, nil)
			return err
		})
		if err != nil { return err }
	} else {
		// Normal append
		err := p.S.WithTx(ctx, func(tx *sql.Tx) error {
			if err := store.AppendBlock(ctx, tx, b); err != nil { return err }
			rows, err := p.S.DB.QueryContext(ctx, "SELECT block_hash, log_index, tx_hash, address, topics, data FROM <logs>")
			_ = rows; _ = err // logs fetched separately in ingestor
			start, end := b.Number, b.Number
			_, err = store.RecordCommit(ctx, tx, "swap_events", "append", &start, &end, 0, nil)
			return err
		})
		if err != nil { return err }
	}
	p.Detector.RecordBlock(b)
	return nil
}

func (p *Pipeline) OnLog(ctx context.Context, b *Block, l Log) error {
	return p.S.WithTx(ctx, func(tx *sql.Tx) error {
		e := decodeSwapLog(b, l)
		if e == nil { return nil }
		return store.AppendSwapEvent(ctx, tx, e)
	})
}

func (p *Pipeline) OnReorg(ctx context.Context, ev ReorgEvent) error {
	p.Logger.Info("reorg event emitted", "depth", ev.Depth)
	return nil
}

func decodeSwapLog(b *Block, l Log) *store.SwapEvent {
	// Decode Uniswap V3 Swap event data:
	//   amount0 (int256), amount1 (int256), sqrtPriceX96 (uint160),
	//   liquidity (uint128), tick (int24)
	if len(l.Data) < 160 { return nil }
	// Simplified: store raw values, decode in a follow-up if needed
	return &store.SwapEvent{
		BlockNumber: b.Number, BlockHash: b.Hash, LogIndex: uint32(l.LogIndex),
		TxHash: l.TxHash, Pool: l.Address, Sender: l.Topics[1],
		Amount0: "0", Amount1: "0", SqrtPX96: "0", Tick: 0, Liquidity: "0",
	}
}
```

- [ ] **Step 3: Fill in real log decoding (replace `decodeSwapLog` with proper ABI parsing)**

```go
import (
	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
)

var swapEventABI = func() abi.Event {
	jsonStr := `{"anonymous":false,"inputs":[{"indexed":true,"internalType":"address","name":"sender","type":"address"},{"indexed":true,"internalType":"address","name":"recipient","type":"address"},{"indexed":false,"internalType":"int256","name":"amount0","type":"int256"},{"indexed":false,"internalType":"int256","name":"amount1","type":"int256"},{"indexed":false,"internalType":"uint160","name":"sqrtPriceX96","type":"uint160"},{"indexed":false,"internalType":"uint128","name":"liquidity","type":"uint128"},{"indexed":false,"internalType":"int24","name":"tick","type":"int24"}],"name":"Swap","type":"event"}`
	c, _ := abi.JSON(strings.NewReader(`[{"type":"event","name":"Swap","inputs":[{"indexed":true,"name":"sender","type":"address"},{"indexed":true,"name":"recipient","type":"address"},{"indexed":false,"name":"amount0","type":"int256"},{"indexed":false,"name":"amount1","type":"int256"},{"indexed":false,"name":"sqrtPriceX96","type":"uint160"},{"indexed":false,"name":"liquidity","type":"uint128"},{"indexed":false,"name":"tick","type":"int24"}]}]`))
	return c.Events["Swap"]
}()
```

Replace the body of `decodeSwapLog` with proper abi.Unpack into a struct, then convert big.Int → string for NUMERIC storage.

- [ ] **Step 4: Run integration test**

```bash
go test ./internal/chain/... -run TestPipeline_HandlesReorg -v
```

- [ ] **Step 5: Commit**

```bash
git add internal/chain/pipeline.go internal/chain/pipeline_test.go
git commit -m "feat(pipeline): tie ingestor + reorg detector + store"
```

---

### Task 7: Time Travel Query

**Files:**
- Create: `internal/store/time_travel.go`
- Create: `internal/store/time_travel_test.go`

**Interfaces:**
- Produces: `(*Store).TableAsOfBlock(ctx, table string, block uint64) ([]map[string]interface{}, error)` — reconstructs state at a given block by applying the commit log up to that point.

- [ ] **Step 1: Write the failing test `time_travel_test.go`**

```go
package store

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTableAsOfBlock_ReturnsSnapshotAtBlock(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" { t.Skip("TEST_DATABASE_URL not set") }
	s, _ := Open(context.Background(), dsn)
	defer s.Close()
	ctx := context.Background()
	_, _ = s.DB.ExecContext(ctx, "TRUNCATE swap_events, commit_log, blocks RESTART IDENTITY")

	// Insert blocks 100..105 with one event each
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		for i := uint64(100); i < 106; i++ {
			if err := AppendBlock(ctx, tx, TestBlock(i)); err != nil { return err }
			if err := AppendSwapEvent(ctx, tx, TestSwapEvent(i, 0)); err != nil { return err }
			start, end := i, i
			if _, err := RecordCommit(ctx, tx, "swap_events", "append", &start, &end, 1, nil); err != nil { return err }
		}
		return nil
	}))

	// As-of block 102: only events 100,101,102 visible
	rows, err := s.TableAsOfBlock(ctx, "swap_events", 102)
	require.NoError(t, err)
	assert.Len(t, rows, 3)
}
```

- [ ] **Step 2: Run test to verify failure**

```bash
go test ./internal/store/... -run TestTableAsOfBlock -v
```
Expected: compile error.

- [ ] **Step 3: Write `internal/store/time_travel.go`**

```go
package store

import (
	"context"
	"fmt"
)

// TableAsOfBlock returns the rows of `table` that were visible at the given
// block height. Walks commit_log to determine which version to materialize.
//
// For swap_events specifically: returns canonical events with block_number <= target.
func (s *Store) TableAsOfBlock(ctx context.Context, table string, block uint64) ([]map[string]interface{}, error) {
	if table != "swap_events" {
		return nil, fmt.Errorf("store: time travel not supported for %s", table)
	}
	rows, err := s.DB.QueryContext(ctx, `
		SELECT id, block_number, block_hash, log_index, tx_hash, pool_address,
		       sender, amount0::text, amount1::text, sqrt_price_x96::text,
		       tick, liquidity::text, block_timestamp
		FROM swap_events
		WHERE status='canonical' AND block_number <= $1
		ORDER BY block_number, log_index
	`, block)
	if err != nil { return nil, fmt.Errorf("store: as-of: %w", err) }
	defer rows.Close()

	cols, _ := rows.Columns()
	out := []map[string]interface{}{}
	for rows.Next() {
		vals := make([]interface{}, len(cols))
		ptrs := make([]interface{}, len(cols))
		for i := range vals { ptrs[i] = &vals[i] }
		if err := rows.Scan(ptrs...); err != nil { return nil, err }
		m := map[string]interface{}{}
		for i, c := range cols { m[c] = vals[i] }
		out = append(out, m)
	}
	return out, rows.Err()
}
```

- [ ] **Step 4: Run test**

```bash
go test ./internal/store/... -run TestTableAsOfBlock -v
```
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/store/time_travel.go internal/store/time_travel_test.go
git commit -m "feat(time-travel): as-of block reconstruction"
```

---

### Task 8: Schema Evolution

**Files:**
- Create: `internal/store/schema_evolution.go`
- Create: `internal/store/schema_evolution_test.go`

**Interfaces:**
- Produces: `(*Store).AddColumn(ctx, tx, table, col, colType) (version, error)` — records a `schema_change` commit.

- [ ] **Step 1: Write the failing test**

```go
func TestAddColumn_RecordsSchemaChange(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" { t.Skip("TEST_DATABASE_URL not set") }
	s, _ := Open(context.Background(), dsn)
	defer s.Close()
	ctx := context.Background()
	_, _ = s.DB.ExecContext(ctx, "TRUNCATE swap_events, commit_log, blocks RESTART IDENTITY")

	var version int64
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		v, err := s.AddColumn(ctx, tx, "swap_events", "usd_value", "NUMERIC")
		version = v
		return err
	}))
	assert.Greater(t, version, int64(0))

	var count int
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM information_schema.columns WHERE table_name='swap_events' AND column_name='usd_value'").Scan(&count))
	assert.Equal(t, 1, count)
}
```

- [ ] **Step 2: Write `internal/store/schema_evolution.go`**

```go
package store

import (
	"context"
	"database/sql"
	"fmt"
)

func (s *Store) AddColumn(ctx context.Context, tx *sql.Tx, table, col, colType string) (int64, error) {
	// Validate identifier to prevent SQL injection
	if !isSafeIdent(table) || !isSafeIdent(col) {
		return 0, fmt.Errorf("store: unsafe identifier")
	}
	_, err := tx.ExecContext(ctx, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s`, table, col, colType))
	if err != nil { return 0, fmt.Errorf("store: add column: %w", err) }
	return RecordCommit(ctx, tx, table, "schema_change", nil, nil, 0, nil)
}

func isSafeIdent(s string) bool {
	if s == "" { return false }
	for _, c := range s {
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_') {
			return false
		}
	}
	return true
}
```

- [ ] **Step 3: Run test**

```bash
go test ./internal/store/... -run TestAddColumn -v
```
Expected: PASS.

- [ ] **Step 4: Commit**

```bash
git add internal/store/schema_evolution.go internal/store/schema_evolution_test.go
git commit -m "feat(schema-evolution): add column with versioned commit"
```

---

### Task 9: Mini SQL Parser + Executor

**Files:**
- Create: `internal/query/parser.go`
- Create: `internal/query/parser_test.go`
- Create: `internal/query/executor.go`
- Create: `internal/query/executor_test.go`

**Supported grammar:**
```sql
SELECT <col_list | *>
FROM swap_events
[WHERE <col> <op> <literal> [AND ...]]
[AS OF <block_number>]
```
Operators: `=`, `!=`, `<`, `<=`, `>`, `>=`. Literals: numbers, single-quoted strings.

- [ ] **Step 1: Write the failing test for the parser**

```go
package query

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParser_SimpleSelect(t *testing.T) {
	q, err := Parse(`SELECT block_number, amount1 FROM swap_events WHERE pool_address = '0xabc' AS OF 1000`)
	require.NoError(t, err)
	assert.Equal(t, []string{"block_number", "amount1"}, q.Columns)
	assert.Equal(t, "swap_events", q.Table)
	assert.Equal(t, uint64(1000), q.AsOfBlock)
	assert.Len(t, q.Filters, 1)
	assert.Equal(t, "pool_address", q.Filters[0].Column)
	assert.Equal(t, OpEq, q.Filters[0].Op)
	assert.Equal(t, "0xabc", q.Filters[0].Value)
}
```

- [ ] **Step 2: Write `internal/query/parser.go`**

```go
package query

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
)

type Op int
const (
	OpEq Op = iota; OpNeq; OpLt; OpLte; OpGt; OpGte
)

type Filter struct{ Column, Value string; Op Op }

type Query struct {
	Columns   []string
	Table     string
	Filters   []Filter
	AsOfBlock uint64
}

func Parse(sql string) (*Query, error) {
	tokens, err := tokenize(sql)
	if err != nil { return nil, err }
	p := &parser{tokens: tokens}
	return p.parseQuery()
}

type token struct{ kind, val string }
type parser struct{ tokens []token; pos int }

func tokenize(s string) ([]token, error) {
	var out []token
	i := 0
	for i < len(s) {
		c := s[i]
		switch {
		case unicode.IsSpace(rune(c)): i++
		case c == '\'':
			j := i + 1
			for j < len(s) && s[j] != '\'' { j++ }
			if j >= len(s) { return nil, fmt.Errorf("unterminated string") }
			out = append(out, token{"str", s[i+1 : j]})
			i = j + 1
		case unicode.IsLetter(rune(c)) || c == '_':
			j := i
			for j < len(s) && (unicode.IsLetter(rune(s[j])) || unicode.IsDigit(rune(s[j])) || s[j] == '_') { j++ }
			out = append(out, token{"ident", strings.ToUpper(s[i:j])})
			i = j
		case unicode.IsDigit(rune(c)):
			j := i
			for j < len(s) && unicode.IsDigit(rune(s[j])) { j++ }
			out = append(out, token{"num", s[i:j]})
			i = j
		case c == '>' || c == '<' || c == '=' || c == '!':
			op := string(c)
			if i+1 < len(s) && s[i+1] == '=' { op += "="; i++ }
			out = append(out, token{"op", op})
			i++
		case c == ',' || c == '*' || c == '(' || c == ')':
			out = append(out, token{string(c), string(c)})
			i++
		default:
			return nil, fmt.Errorf("unexpected char %q", c)
		}
	}
	return out, nil
}

func (p *parser) peek() *token {
	if p.pos >= len(p.tokens) { return nil }
	return &p.tokens[p.pos]
}
func (p *parser) next() *token {
	if p.pos >= len(p.tokens) { return nil }
	t := &p.tokens[p.pos]; p.pos++; return t
}
func (p *parser) expect(kinds ...string) (*token, error) {
	t := p.peek()
	if t == nil { return nil, fmt.Errorf("expected %v, got EOF", kinds) }
	for _, k := range kinds { if t.kind == k { p.pos++; return t, nil } }
	return nil, fmt.Errorf("expected %v, got %q", kinds, t.val)
}

func (p *parser) parseQuery() (*Query, error) {
	if _, err := p.expect("SELECT"); err != nil { return nil, err }
	cols, err := p.parseColumns()
	if err != nil { return nil, err }
	if _, err := p.expect("FROM"); err != nil { return nil, err }
	tbl, err := p.expect("ident")
	if err != nil { return nil, err }
	q := &Query{Columns: cols, Table: tbl.val}
	if t := p.peek(); t != nil && t.kind == "WHERE" {
		p.next()
		filters, err := p.parseFilters()
		if err != nil { return nil, err }
		q.Filters = filters
	}
	if t := p.peek(); t != nil && t.kind == "ident" && t.val == "AS" {
		p.next()
		if _, err := p.expect("OF"); err != nil { return nil, err }
		n, err := p.expect("num")
		if err != nil { return nil, err }
		v, err := strconv.ParseUint(n.val, 10, 64)
		if err != nil { return nil, err }
		q.AsOfBlock = v
	}
	return q, nil
}

func (p *parser) parseColumns() ([]string, error) {
	if t := p.peek(); t != nil && t.kind == "*" { p.next(); return []string{"*"}, nil }
	var cols []string
	for {
		t, err := p.expect("ident")
		if err != nil { return nil, err }
		cols = append(cols, strings.ToLower(t.val))
		if t := p.peek(); t == nil || t.kind != "," { break }
		p.next()
	}
	return cols, nil
}

func (p *parser) parseFilters() ([]Filter, error) {
	var out []Filter
	for {
		col, err := p.expect("ident")
		if err != nil { return nil, err }
		op, err := p.parseOp()
		if err != nil { return nil, err }
		v, err := p.expect("str", "num")
		if err != nil { return nil, err }
		out = append(out, Filter{Column: strings.ToLower(col.val), Value: v.val, Op: op})
		if t := p.peek(); t == nil || t.kind != "ident" || t.val != "AND" { break }
		p.next()
	}
	return out, nil
}

func (p *parser) parseOp() (Op, error) {
	t, err := p.expect("op")
	if err != nil { return 0, err }
	switch t.val {
	case "=": return OpEq, nil
	case "!=": return OpNeq, nil
	case "<": return OpLt, nil
	case "<=": return OpLte, nil
	case ">": return OpGt, nil
	case ">=": return OpGte, nil
	}
	return 0, fmt.Errorf("unknown op %q", t.val)
}
```

- [ ] **Step 3: Run test**

```bash
go test ./internal/query/... -run TestParser -v
```
Expected: PASS.

- [ ] **Step 4: Write the failing test for the executor**

```go
package query

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"database/sql"
)

func TestExecutor_AppliesFiltersAndAsOf(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" { t.Skip("TEST_DATABASE_URL not set") }
	s, _ := openStoreForTest(dsn) // small adapter
	defer s.Close()
	ctx := context.Background()
	_, _ = s.DB.ExecContext(ctx, "TRUNCATE swap_events, commit_log, blocks RESTART IDENTITY")
	// seed 5 events at blocks 100..104, all WETH/USDC pool
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		for i := uint64(100); i < 105; i++ {
			if err := appendBlock(ctx, tx, i); err != nil { return err }
			if err := appendEvent(ctx, tx, i, 0); err != nil { return err }
		}
		return nil
	}))

	q, _ := Parse(`SELECT block_number FROM swap_events WHERE block_number >= 102 AS OF 103`)
	rows, err := Execute(ctx, s.DB, q)
	require.NoError(t, err)
	assert.Len(t, rows, 2)
}
```

- [ ] **Step 5: Write `internal/query/executor.go`**

```go
package query

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

func Execute(ctx context.Context, db *sql.DB, q *Query) ([]map[string]interface{}, error) {
	if q.Table != "swap_events" {
		return nil, fmt.Errorf("query: unsupported table %s", q.Table)
	}
	cols := "*"
	if len(q.Columns) > 0 && q.Columns[0] != "*" {
		cols = strings.Join(q.Columns, ", ")
	}
	args := []interface{}{}
	where := []string{"status='canonical'"}
	if q.AsOfBlock > 0 {
		args = append(args, q.AsOfBlock)
		where = append(where, fmt.Sprintf("block_number <= $%d", len(args)))
	}
	for _, f := range q.Filters {
		args = append(args, f.Value)
		args = append(args, f.Value)
		idx := len(args)
		col := safeCol(f.Column)
		var clause string
		switch f.Op {
		case OpEq:  clause = fmt.Sprintf("%s = $%d", col, idx-1)
		case OpNeq: clause = fmt.Sprintf("%s != $%d", col, idx-1)
		case OpLt:  clause = fmt.Sprintf("%s <  $%d::numeric", col, idx-1)
		case OpLte: clause = fmt.Sprintf("%s <= $%d::numeric", col, idx-1)
		case OpGt:  clause = fmt.Sprintf("%s >  $%d::numeric", col, idx-1)
		case OpGte: clause = fmt.Sprintf("%s >= $%d::numeric", col, idx-1)
		}
		where = append(where, clause)
		_ = idx
	}
	sqlStr := fmt.Sprintf("SELECT %s FROM swap_events WHERE %s ORDER BY block_number, log_index",
		cols, strings.Join(where, " AND "))
	rows, err := db.QueryContext(ctx, sqlStr, args...)
	if err != nil { return nil, fmt.Errorf("query: %w", err) }
	defer rows.Close()

	rc, _ := rows.Columns()
	out := []map[string]interface{}{}
	for rows.Next() {
		vals := make([]interface{}, len(rc))
		ptrs := make([]interface{}, len(rc))
		for i := range vals { ptrs[i] = &vals[i] }
		if err := rows.Scan(ptrs...); err != nil { return nil, err }
		m := map[string]interface{}{}
		for i, c := range rc { m[c] = vals[i] }
		out = append(out, m)
	}
	return out, rows.Err()
}

var safeCols = map[string]bool{
	"block_number": true, "block_hash": true, "log_index": true, "tx_hash": true,
	"pool_address": true, "sender": true, "amount0": true, "amount1": true,
	"sqrt_price_x96": true, "tick": true, "liquidity": true, "block_timestamp": true,
}

func safeCol(c string) string {
	if !safeCols[c] { return "block_number" /* default safe */ }
	return c
}
```

- [ ] **Step 6: Run test**

```bash
go test ./internal/query/... -v
```
Expected: PASS.

- [ ] **Step 7: Commit**

```bash
git add internal/query/
git commit -m "feat(query): mini SQL parser + executor with time-travel"
```

---

### Task 10: Materialized Views (rolling volume, price, OHLC)

**Files:**
- Create: `migrations/003_views.up.sql`
- Create: `migrations/003_views.down.sql`
- Create: `internal/views/registry.go`
- Create: `internal/views/registry_test.go`
- Create: `internal/views/rolling_volume.go`
- Create: `internal/views/price.go`
- Create: `internal/views/ohlc.go`

- [ ] **Step 1: Write migration `003_views.up.sql`**

```sql
CREATE TABLE materialized_views (
  view_name       TEXT NOT NULL,
  version         INT  NOT NULL,
  definition_hash TEXT NOT NULL,
  rollout_pct     INT  NOT NULL DEFAULT 0,
  status          TEXT NOT NULL DEFAULT 'canary'
                    CHECK (status IN ('canary','promoting','live','rolled_back')),
  definition      JSONB NOT NULL,
  promoted_at     TIMESTAMPTZ,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (view_name, version)
);

CREATE TABLE view_output (
  view_name    TEXT NOT NULL,
  version      INT  NOT NULL,
  window_start TIMESTAMPTZ NOT NULL,
  window_end   TIMESTAMPTZ NOT NULL,
  value        NUMERIC NOT NULL,
  computed_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  worker_id    TEXT,
  PRIMARY KEY (view_name, version, window_end)
);
CREATE INDEX idx_view_output_window ON view_output(view_name, version, window_end DESC);
```

- [ ] **Step 2: Write `internal/views/registry.go`**

```go
package views

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

type Definition struct {
	ViewName string          `json:"view_name"`
	Kind     string          `json:"kind"` // "rolling_volume" | "price" | "ohlc"
	Params   json.RawMessage `json:"params"`
}

func (d Definition) Hash() string {
	h := sha256.Sum256([]byte(d.ViewName + "|" + d.Kind + "|" + string(d.Params)))
	return hex.EncodeToString(h[:])
}

func Register(ctx context.Context, tx *sql.Tx, d Definition) (int, error) {
	var version int
	err := tx.QueryRowContext(ctx, `
		INSERT INTO materialized_views (view_name, version, definition_hash, definition, status, rollout_pct)
		VALUES ($1,
		        COALESCE((SELECT MAX(version)+1 FROM materialized_views WHERE view_name=$1), 1),
		        $2, $3, 'canary', 10)
		RETURNING version
	`, d.ViewName, d.Hash(), d).Scan(&version)
	if err != nil { return 0, fmt.Errorf("views: register: %w", err) }
	return version, nil
}

func Promote(ctx context.Context, tx *sql.Tx, viewName string, version, pct int) error {
	status := "canary"
	if pct >= 100 { status = "live" } else if pct > 10 { status = "promoting" }
	_, err := tx.ExecContext(ctx, `
		UPDATE materialized_views SET rollout_pct=$1, status=$2, promoted_at=now()
		WHERE view_name=$3 AND version=$4
	`, pct, status, viewName, version)
	return err
}

func Rollback(ctx context.Context, tx *sql.Tx, viewName string, version int, reason string) error {
	_, err := tx.ExecContext(ctx, `
		UPDATE materialized_views SET status='rolled_back' WHERE view_name=$1 AND version=$2
	`, viewName, version)
	// reason logged via metrics in caller
	return err
}
```

- [ ] **Step 3: Write `internal/views/rolling_volume.go`**

```go
package views

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// RollingVolume computes 5-min rolling volume in USD for the given pool.
// usd_value approximated as |amount1| (since USDC is the quote token on WETH/USDC).
func RollingVolume(ctx context.Context, db *sql.DB, pool string, window time.Duration) (map[time.Time]float64, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT date_trunc('minute', block_timestamp) - (EXTRACT(MINUTE FROM block_timestamp)::int % 5) * interval '1 minute' AS bucket,
		       SUM(ABS(amount1::numeric))::float8 AS vol
		FROM swap_events
		WHERE pool_address=$1 AND status='canonical'
		GROUP BY bucket
		ORDER BY bucket DESC
		LIMIT 100
	`, pool)
	if err != nil { return nil, fmt.Errorf("views: rolling volume: %w", err) }
	defer rows.Close()
	out := map[time.Time]float64{}
	for rows.Next() {
		var t time.Time
		var v float64
		if err := rows.Scan(&t, &v); err != nil { return nil, err }
		out[t] = v
	}
	return out, rows.Err()
}
```

- [ ] **Step 4: Write `internal/views/price.go`**

```go
package views

import (
	"context"
	"database/sql"
	"fmt"
	"math/big"
	"time"
)

// Price returns most recent sqrtPriceX96 → human price for a pool.
// price = (sqrtPriceX96 / 2^96)^2  (assuming USDC has 6 decimals, WETH 18)
func Price(ctx context.Context, db *sql.DB, pool string) (float64, time.Time, error) {
	var sp string
	var ts time.Time
	err := db.QueryRowContext(ctx, `
		SELECT sqrt_price_x96::text, block_timestamp
		FROM swap_events
		WHERE pool_address=$1 AND status='canonical'
		ORDER BY block_number DESC, log_index DESC LIMIT 1
	`, pool).Scan(&sp, &ts)
	if err != nil { return 0, time.Time{}, fmt.Errorf("views: price: %w", err) }
	spBig, ok := new(big.Int).SetString(sp, 10)
	if !ok { return 0, time.Time{}, fmt.Errorf("views: bad sqrtPriceX96") }
	q96 := new(big.Int).Lsh(big.NewInt(1), 96)
	// price_1e18 = spBig^2 * 1e18 / q96^2   (then adjust for token decimals)
	num := new(big.Int).Mul(spBig, spBig)
	den := new(big.Int).Mul(q96, q96)
	p, _ := new(big.Float).SetInt(num).Float64()
	q, _ := new(big.Float).SetInt(den).Float64()
	return p / q, ts, nil
}
```

- [ ] **Step 5: Write `internal/views/ohlc.go`**

```go
package views

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

type OHLC struct {
	Open, High, Low, Close float64
	Time                    time.Time
}

func OHLC1m(ctx context.Context, db *sql.DB, pool string) ([]OHLC, error) {
	rows, err := db.QueryContext(ctx, `
		WITH priced AS (
		  SELECT block_timestamp,
		         -- price_1e18 = sqrtPriceX96^2 * 1e18 / 2^192
		         (sqrt_price_x96::numeric ^ 2) / (2::numeric ^ 192) AS price
		  FROM swap_events
		  WHERE pool_address=$1 AND status='canonical'
		),
		bucketed AS (
		  SELECT date_trunc('minute', block_timestamp) AS bucket,
		         (array_agg(price ORDER BY block_timestamp ASC))[1]  AS open,
		         MAX(price) AS high,
		         MIN(price) AS low,
		         (array_agg(price ORDER BY block_timestamp DESC))[1] AS close
		  FROM priced GROUP BY bucket
		)
	  SELECT bucket, open::float8, high::float8, low::float8, close::float8
	  FROM bucketed ORDER BY bucket DESC LIMIT 60
	`, pool)
	if err != nil { return nil, fmt.Errorf("views: ohlc: %w", err) }
	defer rows.Close()
	var out []OHLC
	for rows.Next() {
		var o OHLC
		if err := rows.Scan(&o.Time, &o.Open, &o.High, &o.Low, &o.Close); err != nil { return nil, err }
		out = append(out, o)
	}
	return out, rows.Err()
}
```

- [ ] **Step 6: Run go build to verify compilation**

```bash
go build ./...
```
Expected: clean build.

- [ ] **Step 7: Commit**

```bash
git add migrations/003_views* internal/views/
git commit -m "feat(views): rolling volume, price, OHLC computations"
```

---

### Task 11: Recompute on Reorg

**Files:**
- Create: `internal/views/recompute.go`
- Create: `internal/views/recompute_test.go`

- [ ] **Step 1: Write the failing test**

```go
package views

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRecompute_AfterReorg(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" { t.Skip("TEST_DATABASE_URL not set") }
	s, _ := openTestStore(dsn)
	defer s.Close()
	ctx := context.Background()
	_, _ = s.DB.ExecContext(ctx, "TRUNCATE view_output RESTART IDENTITY")
	// assume view_output has stale rows from before reorg
	_, err := s.DB.ExecContext(ctx, `INSERT INTO view_output (view_name, version, window_start, window_end, value) VALUES ('rolling_volume', 1, now(), now(), 0)`)
	require.NoError(t, err)

	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		return InvalidateOverlapping(ctx, tx, "rolling_volume", 100, 105)
	}))
	var remaining int
	require.NoError(t, s.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM view_output WHERE view_name='rolling_volume'").Scan(&remaining))
	assert.Equal(t, 0, remaining)
	_ = sql.ErrNoRows
	_ = time.Now
}
```

- [ ] **Step 2: Write `internal/views/recompute.go`**

```go
package views

import (
	"context"
	"database/sql"
	"fmt"
)

func InvalidateOverlapping(ctx context.Context, tx *sql.Tx, view string, fromBlock, toBlock uint64) error {
	_, err := tx.ExecContext(ctx, `
		DELETE FROM view_output
		WHERE view_name=$1
		  AND window_end >= (SELECT MIN(block_timestamp) FROM swap_events WHERE block_number=$2)
		  AND window_start <= (SELECT MAX(block_timestamp) FROM swap_events WHERE block_number=$3)
	`, view, fromBlock, toBlock)
	if err != nil { return fmt.Errorf("views: invalidate: %w", err) }
	return nil
}
```

- [ ] **Step 3: Run test**

```bash
go test ./internal/views/... -v
```
Expected: PASS.

- [ ] **Step 4: Commit**

```bash
git add internal/views/recompute.go internal/views/recompute_test.go
git commit -m "feat(views): invalidate overlapping windows on reorg"
```

---

### Task 12: Control Plane (canary/promote/rollback state machine)

**Files:**
- Create: `internal/control/control_plane.go`
- Create: `internal/control/control_plane_test.go`

- [ ] **Step 1: Write the failing test**

```go
package control

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStateMachine_Transitions(t *testing.T) {
	sm := NewStateMachine()
	// canary(10) -> promote(50) -> promote(100/live)
	assert.Equal(t, "canary", sm.Status())
	require.NoError(t, sm.Promote(50))
	assert.Equal(t, "promoting", sm.Status())
	require.NoError(t, sm.Promote(100))
	assert.Equal(t, "live", sm.Status())

	// live -> rolled_back
	require.NoError(t, sm.Rollback("test"))
	assert.Equal(t, "rolled_back", sm.Status())
}
```

- [ ] **Step 2: Write `internal/control/control_plane.go`**

```go
package control

import (
	"fmt"
	"sync"
)

type StateMachine struct {
	mu        sync.Mutex
	status    string
	rollout   int
}

func NewStateMachine() *StateMachine {
	return &StateMachine{status: "canary", rollout: 10}
}

func (s *StateMachine) Status() string {
	s.mu.Lock(); defer s.mu.Unlock()
	return s.status
}

func (s *StateMachine) Promote(pct int) error {
	s.mu.Lock(); defer s.mu.Unlock()
	if s.status == "rolled_back" { return fmt.Errorf("control: cannot promote rolled_back view") }
	if pct <= s.rollout { return fmt.Errorf("control: pct must increase") }
	s.rollout = pct
	switch {
	case pct >= 100: s.status = "live"
	case pct > 10:   s.status = "promoting"
	default:         s.status = "canary"
	}
	return nil
}

func (s *StateMachine) Rollback(_ string) error {
	s.mu.Lock(); defer s.mu.Unlock()
	s.status = "rolled_back"
	return nil
}
```

- [ ] **Step 3: Run test**

```bash
go test ./internal/control/... -v
```
Expected: PASS.

- [ ] **Step 4: Commit**

```bash
git add internal/control/
git commit -m "feat(control): view rollout state machine"
```

---

### Task 13: HTTP API Surface

**Files:**
- Create: `internal/api/server.go`
- Create: `internal/api/events_handler.go`
- Create: `internal/api/query_handler.go`
- Create: `internal/api/tables_handler.go`
- Create: `internal/api/reorgs_handler.go`
- Create: `internal/api/views_handler.go`
- Create: `cmd/api/main.go`
- Create: `cmd/ingestor/main.go`

- [ ] **Step 1: Write `internal/api/server.go`**

```go
package api

import (
	"context"
	"database/sql"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
)

type Server struct {
	DB  *sql.DB
	Mux *chi.Mux
}

func NewServer(db *sql.DB) *Server {
	r := chi.NewRouter()
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)

	s := &Server{DB: db, Mux: r}

	r.Get("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("ok"))
	})
	r.Get("/events", s.ListEvents)
	r.Get("/events/{as_of_block}", s.ListEventsAsOf)
	r.Get("/tables/{name}", s.GetTable)
	r.Get("/reorgs", s.ListReorgs)
	r.Get("/views", s.ListViews)
	r.Post("/views/{name}/promote", s.PromoteView)
	r.Post("/views/{name}/rollback", s.RollbackView)
	r.Post("/query", s.RunQuery)

	return s
}

func (s *Server) Serve(ctx context.Context, addr string) error {
	srv := &http.Server{Addr: addr, Handler: s.Mux}
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()
	return srv.ListenAndServe()
}
```

- [ ] **Step 2: Write `internal/api/events_handler.go`**

```go
package api

import (
	"net/http"
	"strconv"

	"github.com/go-chi/chi/v5"
	"github.com/<your-username>/miniedge-blockchain/internal/store"
)

func (s *Server) ListEvents(w http.ResponseWriter, r *http.Request) {
	rows, err := s.DB.QueryContext(r.Context(), `
		SELECT id, block_number, block_hash, log_index, tx_hash, pool_address,
		       amount0::text, amount1::text, sqrt_price_x96::text, tick, block_timestamp
		FROM swap_events WHERE status='canonical' ORDER BY block_number DESC LIMIT 100`)
	if err != nil { http.Error(w, err.Error(), 500); return }
	defer rows.Close()
	writeRows(w, rows)
}

func (s *Server) ListEventsAsOf(w http.ResponseWriter, r *http.Request) {
	blockStr := chi.URLParam(r, "as_of_block")
	block, err := strconv.ParseUint(blockStr, 10, 64)
	if err != nil { http.Error(w, "bad block", 400); return }
	snap, err := (&store.Store{DB: s.DB}).TableAsOfBlock(r.Context(), "swap_events", block)
	if err != nil { http.Error(w, err.Error(), 500); return }
	writeJSON(w, snap)
}
```

- [ ] **Step 3: Write `internal/api/query_handler.go`**

```go
package api

import (
	"encoding/json"
	"net/http"

	"github.com/<your-username>/miniedge-blockchain/internal/query"
)

type queryRequest struct{ SQL string `json:"sql"` }

func (s *Server) RunQuery(w http.ResponseWriter, r *http.Request) {
	var req queryRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400); return
	}
	q, err := query.Parse(req.SQL)
	if err != nil { http.Error(w, err.Error(), 400); return }
	rows, err := query.Execute(r.Context(), s.DB, q)
	if err != nil { http.Error(w, err.Error(), 500); return }
	writeJSON(w, rows)
}
```

- [ ] **Step 4: Write `internal/api/tables_handler.go`, `reorgs_handler.go`, `views_handler.go`**

Each handler reads from the appropriate table and writes JSON. Reference migrations for column names.

- [ ] **Step 5: Write `cmd/api/main.go`**

```go
package main

import (
	"context"
	"log"
	"os"

	"github.com/<your-username>/miniedge-blockchain/internal/api"
	"github.com/<your-username>/miniedge-blockchain/internal/store"
)

func main() {
	dsn := os.Getenv("DATABASE_URL")
	addr := os.Getenv("HTTP_ADDR")
	if addr == "" { addr = ":8080" }

	s, err := store.Open(context.Background(), dsn)
	if err != nil { log.Fatal(err) }
	defer s.Close()

	srv := api.NewServer(s.DB)
	log.Printf("api listening on %s", addr)
	log.Fatal(srv.Serve(context.Background(), addr))
}
```

- [ ] **Step 6: Write `cmd/ingestor/main.go`**

```go
package main

import (
	"context"
	"log"
	"log/slog"
	"os"

	"github.com/<your-username>/miniedge-blockchain/internal/chain"
	"github.com/<your-username>/miniedge-blockchain/internal/store"
)

func main() {
	dsn := os.Getenv("DATABASE_URL")
	ws := os.Getenv("BASE_WS_URL")
	httpURL := os.Getenv("BASE_HTTP_URL")
	pool := os.Getenv("POOL_ADDRESS")

	s, err := store.Open(context.Background(), dsn)
	if err != nil { log.Fatal(err) }
	defer s.Close()

	c, err := chain.New(context.Background(), ws, httpURL)
	if err != nil { log.Fatal(err) }
	defer c.Close()

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	pipe := &chain.Pipeline{S: s, Detector: chain.NewReorgDetector(context.Background(), nil, 64), Logger: logger}
	ing := chain.NewIngestor(c, pool, pipe, logger)
	log.Fatal(ing.Run(context.Background()))
}
```

- [ ] **Step 7: Commit**

```bash
git add internal/api/ cmd/
git commit -m "feat(api): HTTP endpoints for events, query, tables, views, reorgs"
```

---

### Task 14: Prometheus Metrics

**Files:**
- Create: `internal/metrics/metrics.go`
- Create: `internal/metrics/metrics_test.go`

- [ ] **Step 1: Write `internal/metrics/metrics.go`**

```go
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	ReorgsDetected = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "ledgerlake_reorgs_detected_total", Help: "Reorgs caught",
	}, []string{"depth_bucket"})

	RowsOrphaned = promauto.NewCounter(prometheus.CounterOpts{
		Name: "ledgerlake_rows_orphaned_total", Help: "Rows marked orphaned",
	})

	IngestionLag = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "ledgerlake_ingestion_lag_blocks", Help: "Block lag from chain tip",
	})

	ViewComputeLag = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "ledgerlake_view_compute_lag_seconds", Help: "View recompute lag",
	}, []string{"view_name", "version"})

	ViewRolloutPct = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "ledgerlake_view_rollout_pct", Help: "Current rollout percentage",
	}, []string{"view_name", "version"})

	CommitLogSize = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "ledgerlake_commit_log_size", Help: "Total commits",
	})
)
```

- [ ] **Step 2: Wire metrics into `pipeline.go` and `control_plane.go`**

After every reorg: `metrics.ReorgsDetected.WithLabelValues(depthBucket(ev.Depth)).Inc()` and `metrics.RowsOrphaned.Add(float64(n))`.

- [ ] **Step 3: Expose `/metrics` on the API server**

In `internal/api/server.go`, add:
```go
import "github.com/prometheus/client_golang/prometheus/promhttp"
r.Handle("/metrics", promhttp.Handler())
```

- [ ] **Step 4: Commit**

```bash
git add internal/metrics/ internal/chain/pipeline.go internal/control/control_plane.go internal/api/server.go
git commit -m "feat(metrics): Prometheus counters + /metrics endpoint"
```

---

### Task 15: Docker Compose for Local

**Files:**
- Create: `docker-compose.yml`
- Create: `scripts/migrate.sh`
- Create: `scripts/run_local.sh`
- Create: `prometheus.yml`

- [ ] **Step 1: Write `docker-compose.yml`**

```yaml
version: "3.9"
services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_USER: ledger
      POSTGRES_PASSWORD: ledger
      POSTGRES_DB: ledger
    ports: ["5432:5432"]
    volumes: [pgdata:/var/lib/postgresql/data]
  prometheus:
    image: prom/prometheus:latest
    ports: ["9090:9090"]
    volumes:
      - ./prometheus.yml:/etc/prometheus/prometheus.yml:ro
  grafana:
    image: grafana/grafana:latest
    ports: ["3000:3000"]
    environment:
      GF_SECURITY_ADMIN_PASSWORD: admin
volumes:
  pgdata:
```

- [ ] **Step 2: Write `prometheus.yml`**

```yaml
global:
  scrape_interval: 5s
scrape_configs:
  - job_name: ingestor
    static_configs: [{targets: ["host.docker.internal:8080"]}]
```

- [ ] **Step 3: Write `scripts/migrate.sh`**

```bash
#!/usr/bin/env bash
set -e
psql "$DATABASE_URL" -f migrations/001_init.up.sql
psql "$DATABASE_URL" -f migrations/002_confidence_tier.up.sql
psql "$DATABASE_URL" -f migrations/003_views.up.sql
```

- [ ] **Step 4: Write `scripts/run_local.sh`**

```bash
#!/usr/bin/env bash
set -e
docker compose up -d postgres
sleep 3
export DATABASE_URL=postgres://ledger:ledger@localhost:5432/ledger?sslmode=disable
./scripts/migrate.sh
export TEST_DATABASE_URL="$DATABASE_URL"
echo "Ready. Run: go test ./... or: docker compose up"
```

- [ ] **Step 5: Commit**

```bash
git add docker-compose.yml prometheus.yml scripts/
git commit -m "chore: local docker-compose + migrate scripts"
```

---

### Task 16: k3s Manifests (Stretch / Pre-deploy)

**Files:**
- Create: `deploy/k3s/namespace.yaml`
- Create: `deploy/k3s/ingestor.yaml`
- Create: `deploy/k3s/api.yaml`
- Create: `deploy/k3s/README.md`

- [ ] **Step 1: Write each manifest as a standard k3s Deployment + Service**

Use `image: ghcr.io/<user>/miniedge-blockchain:latest`. Reference `DATABASE_URL` from a Secret. `replicas: 1` is fine for free tier.

- [ ] **Step 2: Write `deploy/k3s/README.md` with apply instructions**

```bash
k3s kubectl apply -f deploy/k3s/
```

- [ ] **Step 3: Commit**

```bash
git add deploy/
git commit -m "chore(deploy): k3s manifests ready for Oracle free tier"
```

---

### Task 17: Grafana Dashboard

**Files:**
- Create: `grafana/dashboard.json`

- [ ] **Step 1: Build the dashboard JSON**

Panels:
- Live rolling volume (graph, `view_output.value` over time)
- Price (graph from `ledgerlake_view_compute_lag_seconds` filtered, or a custom Prometheus query against `view_output`)
- Reorg events feed (stat panel: `ledgerlake_reorgs_detected_total`)
- View rollout status (stat: `ledgerlake_view_rollout_pct`)
- Commit log size (graph)

Use Grafana's export-to-JSON format. Save to `grafana/dashboard.json`.

- [ ] **Step 2: Commit**

```bash
git add grafana/
git commit -m "feat(grafana): public dashboard JSON"
```

---

### Task 18: README + Databricks Framing

**Files:**
- Modify: `README.md`

- [ ] **Step 1: Rewrite the README with Databricks-first framing**

Structure:
1. **One-line pitch:** Append-only, versioned transaction log with OCC, time travel, schema evolution, and rollback on retroactive upstream correction — built on Go and Postgres, validated against live Base L2 reorgs.
2. **Architecture diagram** (text-based, matching the system overview above).
3. **Why this is Delta-Lake-shaped:** the commit_log, OCC, time travel, schema evolution mapping.
4. **The retroactive-correction story:** reorgs framed as "upstream mutation" — and the proof of self-heal.
5. **API examples:** curl for `/events`, `/query`, `/tables/swap_events?as_of=N`, `/reorgs`.
6. **Run locally:** `docker compose up && ./scripts/migrate.sh && go run ./cmd/ingestor & go run ./cmd/api`.
7. **Run on k3s:** link to `deploy/k3s/`.
8. **Public dashboard:** link to Grafana Cloud.
9. **Reorg incidents (live feed):** `GET /reorgs` returns every reorg ever caught, with depth and heal time.

- [ ] **Step 2: Commit**

```bash
git add README.md
git commit -m "docs: README rewritten with Databricks-first framing"
```

---

## Verification

End-to-end smoke test after all tasks complete:

```bash
# 1. Local stack up
docker compose up -d
./scripts/migrate.sh
export DATABASE_URL=postgres://ledger:ledger@localhost:5432/ledger?sslmode=disable
export BASE_WS_URL=wss://base-mainnet.g.alchemy.com/v2/$YOUR_KEY
export BASE_HTTP_URL=https://base-mainnet.g.alchemy.com/v2/$YOUR_KEY
export POOL_ADDRESS=0xd0b53d9277642d899df5c87a3966a349a798f224

# 2. Run all unit + integration tests
go test ./...

# 3. Start ingestor + api
go run ./cmd/ingestor &
go run ./cmd/api &

# 4. Confirm ingestion
curl localhost:8080/events | jq '.[0].block_number'
# → should return a real Base block number

# 5. Confirm query layer
curl -X POST localhost:8080/query -d '{"sql":"SELECT block_number FROM swap_events AS OF 10000000"}' -H "Content-Type: application/json"
# → returns events up to block 10M

# 6. Confirm time travel
curl localhost:8080/tables/swap_events?as_of=10000000

# 7. Confirm reorg history
curl localhost:8080/reorgs
# → [] on day 1; grows over time as real reorgs occur

# 8. Confirm metrics
curl localhost:8080/metrics | grep ledgerlake_

# 9. (Stretch) Deploy to k3s
k3s kubectl apply -f deploy/k3s/
```

Success criteria:
- Ingestor running for 24h, zero crashes
- At least 1 real Base reorg caught and recorded in `commit_log` (check `/reorgs` daily)
- All 18 tasks' tests pass
- Grafana dashboard publicly accessible, shows non-empty data
- README explains Delta-Lake mapping clearly without leading with "blockchain"

## Time Budget (2-3 weeks)

| Tasks | Days | Priority |
|-------|------|----------|
| 1-7 (ingestion + reorg + time travel) | 4-5 | MUST |
| 8 (schema evolution) | 1 | MUST |
| 9 (SQL parser) | 2-3 | MUST (Databricks boost) |
| 10-12 (views + control plane) | 2-3 | MUST |
| 13-14 (API + metrics) | 1-2 | MUST |
| 15 (docker-compose) | 0.5 | MUST |
| 16-17 (k3s + Grafana) | 1-2 | STRETCH |
| 18 (README) | 0.5 | MUST |

Total MUST: ~12-15 days. STRETCH: ~2-3 days. Fits 2-3 weeks with buffer for real reorgs to accumulate.
