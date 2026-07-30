package api

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"

	"miniedge/blockchain/internal/testdb"
)

// testPool is the real Base WETH/USDC 0.05% pool this project indexes,
// matching internal/store's and internal/views' own test fixtures.
const testPool = "0xd0b53d9277642d899df5c87a3966a349a798f224"

// openTestServer opens TEST_DATABASE_URL, skipping the calling test cleanly
// if that variable is not set (project convention — see
// internal/views/registry_test.go's openTestViews and internal/testdb's
// package doc comment for why this is a project-wide rule, not a
// per-package choice), takes the cross-package advisory lock, and
// truncates every table this package's handlers touch.
//
// It is the only place in this package that opens the database. `go test
// ./...` runs every package's tests as a separate process, in parallel,
// against the single database TEST_DATABASE_URL names — internal/api reads
// and writes swap_events, commit_log, blocks, materialized_views and
// view_output, all of which other packages' tests also truncate, so
// skipping the shared lock here would let this package's tests race every
// one of them.
func openTestServer(t *testing.T) *Server {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping live DB test")
	}
	db, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	require.NoError(t, db.PingContext(context.Background()))
	t.Cleanup(func() { _ = db.Close() })

	release, err := testdb.Acquire(context.Background(), db)
	require.NoError(t, err)
	t.Cleanup(release)

	_, err = db.ExecContext(context.Background(),
		"TRUNCATE swap_events, commit_log, blocks, materialized_views, view_output RESTART IDENTITY")
	require.NoError(t, err)

	return NewServer(db, nil)
}

// swapRow is one seeded swap_events row for this package's tests. Zero
// fields get sensible defaults from insertSwap, mirroring
// internal/query's and internal/views' own swapRow/insertSwap helpers, so
// a test only names what it is actually about.
type swapRow struct {
	block    uint64
	logIndex int
	status   string // 'canonical' | 'orphaned'; defaults to 'canonical'
	amount0  string
	amount1  string
	sqrtPX96 string
	ts       time.Time
}

func insertSwap(t *testing.T, db *sql.DB, r swapRow) {
	t.Helper()
	if r.status == "" {
		r.status = "canonical"
	}
	if r.amount0 == "" {
		r.amount0 = "1000"
	}
	if r.amount1 == "" {
		r.amount1 = "-1000"
	}
	if r.sqrtPX96 == "" {
		r.sqrtPX96 = "79228162514264337593543950336" // 2^96: raw price 1
	}
	if r.ts.IsZero() {
		r.ts = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(r.block) * time.Minute)
	}

	_, err := db.ExecContext(context.Background(), `
		INSERT INTO swap_events
		  (block_number, block_hash, parent_hash, log_index, tx_hash, pool_address,
		   sender, amount0, amount1, sqrt_price_x96, tick, liquidity,
		   block_timestamp, status)
		VALUES ($1, $2, $3, $4, $5, $6, '0xsender', $7::numeric, $8::numeric, $9::numeric,
		        0, '1000000'::numeric, $10, $11)
	`,
		r.block, fmt.Sprintf("0xblock%d-%s-%d", r.block, r.status, r.logIndex),
		fmt.Sprintf("0xblock%d", r.block-1), r.logIndex,
		fmt.Sprintf("0xtx%d-%d", r.block, r.logIndex), testPool,
		r.amount0, r.amount1, r.sqrtPX96, r.ts, r.status)
	require.NoError(t, err)
}

// insertCommit writes one commit_log row directly, bypassing
// store.RecordCommit (this package must not import internal/store's
// unexported test helpers, and store.RecordCommit itself needs nothing
// this raw INSERT does not already do).
func insertCommit(t *testing.T, db *sql.DB, table, operation string, fromBlock, toBlock uint64, affected int) int64 {
	t.Helper()
	var id int64
	err := db.QueryRowContext(context.Background(), `
		INSERT INTO commit_log (table_name, operation, block_range_start, block_range_end, affected_row_count)
		VALUES ($1, $2, $3, $4, $5)
		RETURNING version_id
	`, table, operation, fromBlock, toBlock, affected).Scan(&id)
	require.NoError(t, err)
	return id
}

// registerView inserts a materialized_views row directly at a chosen
// status/percentage, for tests that need a specific starting state rather
// than the 'canary'/10% views.Register always starts at.
func registerView(t *testing.T, db *sql.DB, viewName string, version int, status string, pct int) {
	t.Helper()
	_, err := db.ExecContext(context.Background(), `
		INSERT INTO materialized_views (view_name, version, definition_hash, definition, status, rollout_pct)
		VALUES ($1, $2, 'testhash', '{"view_name":"x","kind":"price"}'::jsonb, $3, $4)
	`, viewName, version, status, pct)
	require.NoError(t, err)
}

// insertViewOutput writes one view_output row directly.
func insertViewOutput(t *testing.T, db *sql.DB, viewName string, version int, windowStart, windowEnd time.Time, value string) {
	t.Helper()
	_, err := db.ExecContext(context.Background(), `
		INSERT INTO view_output (view_name, version, window_start, window_end, value)
		VALUES ($1, $2, $3, $4, $5::numeric)
	`, viewName, version, windowStart, windowEnd, value)
	require.NoError(t, err)
}

// doRequest runs one HTTP request straight through the server's chi router
// (net/http/httptest, per this task's brief) and returns the recorded
// response, so every test in this package exercises the real routing,
// middleware and handler together rather than calling a handler function
// directly.
func doRequest(s *Server, method, path string, body io.Reader) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, body)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	s.Mux.ServeHTTP(rec, req)
	return rec
}

// decodeBody unmarshals rec's body into v, failing the test with the raw
// body on any error — a decode failure almost always means the response
// was not what the test expected, and seeing the actual bytes is worth
// more than a generic json error.
func decodeBody(t *testing.T, rec *httptest.ResponseRecorder, v interface{}) {
	t.Helper()
	require.NoErrorf(t, json.Unmarshal(rec.Body.Bytes(), v), "body: %s", rec.Body.String())
}

// jsonBody marshals v into an io.Reader suitable for doRequest.
func jsonBody(t *testing.T, v interface{}) io.Reader {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return bytes.NewReader(b)
}
