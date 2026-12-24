package query

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"miniedge/blockchain/internal/testdb"
)

// openTestDB opens TEST_DATABASE_URL, skipping the calling test cleanly if
// that variable is not set (project convention: a live-DB test never fails
// merely because no database is configured), and truncates swap_events so
// each test starts from a known-empty table.
//
// It is the only place in this package that opens the database, and it takes
// the module-wide advisory lock before truncating. That is not optional:
// `go test ./...` runs this package, internal/store and internal/chain as
// separate processes in parallel against the single database
// TEST_DATABASE_URL names, so a TRUNCATE here would otherwise delete rows a
// store test wrote a millisecond earlier. The resulting failures look like
// bugs in code that is fine, and they move around between runs. See
// internal/testdb for the full explanation.
func openTestDB(t *testing.T) *sql.DB {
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

	_, err = db.ExecContext(context.Background(), "TRUNCATE swap_events RESTART IDENTITY")
	require.NoError(t, err)
	return db
}

// swapRow is one seeded swap_events row. Zero fields get sensible defaults
// from insertSwap, so a test only names what it is actually about.
//
// The seeding is done with plain INSERTs rather than through internal/store:
// this package must not import store (that independence is what keeps
// Execute taking a bare *sql.DB), and store's own seeding helpers are
// unexported test helpers inside that package anyway.
type swapRow struct {
	block      uint64
	logIndex   int
	txHash     string
	pool       string
	sender     string
	amount0    string
	amount1    string
	tick       int
	confidence string // 'unsafe' | 'safe' | 'finalized'
	status     string // 'canonical' | 'orphaned'
	ts         time.Time
	blockHash  string
	parentHash string
}

var seedEpoch = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

func insertSwap(t *testing.T, db *sql.DB, r swapRow) {
	t.Helper()
	if r.txHash == "" {
		r.txHash = fmt.Sprintf("0xtx%d-%d", r.block, r.logIndex)
	}
	if r.pool == "" {
		r.pool = "0xpool"
	}
	if r.sender == "" {
		r.sender = "0xsender"
	}
	if r.amount0 == "" {
		r.amount0 = "100"
	}
	if r.amount1 == "" {
		r.amount1 = "-100"
	}
	if r.confidence == "" {
		r.confidence = "unsafe"
	}
	if r.status == "" {
		r.status = "canonical"
	}
	if r.ts.IsZero() {
		r.ts = seedEpoch.Add(time.Duration(r.block) * time.Second)
	}

	if r.blockHash == "" {
		r.blockHash = fmt.Sprintf("0xblock%d-%s", r.block, r.status)
	}
	if r.parentHash == "" {
		r.parentHash = fmt.Sprintf("0xblock%d", r.block-1)
	}

	_, err := db.ExecContext(context.Background(), `
		INSERT INTO swap_events
		  (block_number, block_hash, parent_hash, log_index, tx_hash, pool_address,
		   sender, amount0, amount1, sqrt_price_x96, tick, liquidity,
		   block_timestamp, confidence, status)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8::numeric, $9::numeric,
		        '79228162514264337593543950336'::numeric, $10, '1000'::numeric,
		        $11, $12, $13)
	`,
		r.block, r.blockHash, r.parentHash,
		r.logIndex, r.txHash, r.pool, r.sender, r.amount0, r.amount1, r.tick,
		r.ts, r.confidence, r.status)
	require.NoError(t, err)
}

// seedBlocks writes one canonical swap per height in [from, to].
func seedBlocks(t *testing.T, db *sql.DB, from, to uint64) {
	t.Helper()
	for n := from; n <= to; n++ {
		insertSwap(t, db, swapRow{block: n})
	}
}

// mustParse fails the test if the SQL does not parse, so executor tests read
// as executor tests.
func mustParse(t *testing.T, sqlText string) *Query {
	t.Helper()
	q, err := Parse(sqlText)
	require.NoError(t, err, "this test is about Execute, so its SQL must parse")
	return q
}

// blockNumbersOf extracts block_number from a result set as strings, so the
// assertion is about which heights came back rather than which integer type
// the driver chose (same approach as internal/store's time-travel tests).
func blockNumbersOf(t *testing.T, rows []map[string]interface{}) []string {
	t.Helper()
	out := make([]string, len(rows))
	for i, r := range rows {
		v, ok := r["block_number"]
		require.True(t, ok, "row %d has no block_number", i)
		out[i] = fmt.Sprintf("%v", v)
	}
	return out
}

// TestExecute_FiltersAndAsOfCombined is the brief's core scenario: a WHERE
// clause and an AS OF height have to both apply, and their bind parameters
// have to line up with their placeholders.
func TestExecute_FiltersAndAsOfCombined(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	seedBlocks(t, db, 100, 104)

	rows, err := Execute(ctx, db, mustParse(t,
		`SELECT block_number FROM swap_events WHERE block_number >= 102 AS OF 103`))
	require.NoError(t, err)
	assert.Equal(t, []string{"102", "103"}, blockNumbersOf(t, rows),
		"the filter bounds it below and AS OF bounds it above")
}

// TestExecute_MultipleFiltersEachBindExactlyOneParameter is the test the
// brief's double-append bug would fail: every filter must contribute one
// argument and one placeholder. With more parameters than placeholders
// Postgres rejects the statement outright; with them misaligned the answer
// is silently wrong.
func TestExecute_MultipleFiltersEachBindExactlyOneParameter(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	insertSwap(t, db, swapRow{block: 100, pool: "0xaaa", tick: 10})
	insertSwap(t, db, swapRow{block: 101, pool: "0xbbb", tick: 10})
	insertSwap(t, db, swapRow{block: 102, pool: "0xaaa", tick: -5})
	insertSwap(t, db, swapRow{block: 103, pool: "0xaaa", tick: 10})

	rows, err := Execute(ctx, db, mustParse(t,
		`SELECT block_number, pool_address, tick FROM swap_events `+
			`WHERE pool_address = '0xaaa' AND tick > -6 AND block_number < 103 AS OF 200`))
	require.NoError(t, err)
	require.Len(t, rows, 2)
	assert.Equal(t, []string{"100", "102"}, blockNumbersOf(t, rows))
	assert.Equal(t, "0xaaa", fmt.Sprintf("%v", rows[0]["pool_address"]))
}

// TestExecute_AsOfZeroReturnsNoRows is the executor half of the HasAsOf
// distinction. `AS OF 0` asks for the chain before anything existed; an
// executor that tests `if AsOfBlock > 0` answers it with the entire table.
// The second half of the test is what makes the first half mean anything:
// the same query without AS OF must return everything.
func TestExecute_AsOfZeroReturnsNoRows(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	seedBlocks(t, db, 100, 104)

	rows, err := Execute(ctx, db, mustParse(t, `SELECT block_number FROM swap_events AS OF 0`))
	require.NoError(t, err)
	assert.Empty(t, rows, "no block is at or below height 0, so nothing can be returned")

	all, err := Execute(ctx, db, mustParse(t, `SELECT block_number FROM swap_events`))
	require.NoError(t, err)
	assert.Len(t, all, 5, "with no AS OF at all the same query returns the whole table")
}

// TestExecute_OrphanedRowsAreNeverReturned pins the semantics this package's
// doc comment claims. A row orphaned by a reorg does not come back just
// because its height is below the AS OF target: the executor reads status as
// it stands now, so `AS OF N` is "the canonical chain truncated at N", not
// "the table as it looked when N was the tip".
func TestExecute_OrphanedRowsAreNeverReturned(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	insertSwap(t, db, swapRow{block: 100})
	insertSwap(t, db, swapRow{block: 101, status: "orphaned"})
	insertSwap(t, db, swapRow{block: 102})

	rows, err := Execute(ctx, db, mustParse(t, `SELECT block_number FROM swap_events AS OF 105`))
	require.NoError(t, err)
	assert.Equal(t, []string{"100", "102"}, blockNumbersOf(t, rows),
		"height 101 is below the as-of target but is no longer canonical")

	// And the row really is there to be wrongly returned.
	var orphaned int
	require.NoError(t, db.QueryRowContext(ctx,
		"SELECT count(*) FROM swap_events WHERE status = 'orphaned'").Scan(&orphaned))
	require.Equal(t, 1, orphaned)
}

// TestExecute_UnknownColumnInSelectListIsAnError covers the SELECT list,
// which the brief never validated at all — it joined the parsed column names
// straight into the statement text.
func TestExecute_UnknownColumnInSelectListIsAnError(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	seedBlocks(t, db, 100, 101)

	_, err := Execute(ctx, db, mustParse(t, `SELECT nonexistent_column FROM swap_events`))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "nonexistent_column", "the message must name the offending column")
	assert.Contains(t, err.Error(), "swap_events")
}

// TestExecute_UnknownColumnInWhereIsAnErrorNamingIt is the worst defect in
// the brief: safeCol substituted block_number for any unrecognised column,
// so `WHERE nonexistent_column = '0xabc'` became `WHERE block_number =
// '0xabc'` — a confidently returned wrong answer with no error anywhere.
func TestExecute_UnknownColumnInWhereIsAnErrorNamingIt(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	seedBlocks(t, db, 100, 104)

	_, err := Execute(ctx, db, mustParse(t,
		`SELECT block_number FROM swap_events WHERE nonexistent_column = '0xabc'`))
	require.Error(t, err, "an unknown filter column must never be silently replaced by a real one")
	assert.Contains(t, err.Error(), "nonexistent_column")
}

// TestExecute_FilterOnStatusIsRejected: the executor always pins
// status = 'canonical', so a user filter on status could only either
// contradict that pin or be quietly dropped. Both are worse than saying so.
func TestExecute_FilterOnStatusIsRejected(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	insertSwap(t, db, swapRow{block: 100, status: "orphaned"})

	_, err := Execute(ctx, db, mustParse(t,
		`SELECT block_number FROM swap_events WHERE status = 'orphaned'`))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "status")
	assert.Contains(t, err.Error(), "canonical", "the message must explain what the executor does instead")
}

// TestExecute_ConfidenceIsFilterable is the counterpart: confidence is a
// perfectly good thing to filter on, and "which of these swaps are on
// finalized blocks" is one of the most useful questions this layer answers.
func TestExecute_ConfidenceIsFilterable(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	insertSwap(t, db, swapRow{block: 100, confidence: "finalized"})
	insertSwap(t, db, swapRow{block: 101, confidence: "safe"})
	insertSwap(t, db, swapRow{block: 102, confidence: "finalized"})

	rows, err := Execute(ctx, db, mustParse(t,
		`SELECT block_number, confidence FROM swap_events WHERE confidence = 'finalized'`))
	require.NoError(t, err)
	assert.Equal(t, []string{"100", "102"}, blockNumbersOf(t, rows))
}

// TestExecute_TextColumnOrderingComparison is what the brief's unconditional
// ::numeric cast broke. Comparing a text column with < or > is legitimate
// (Postgres orders text by collation), and casting the bound value to
// numeric makes the whole statement fail.
func TestExecute_TextColumnOrderingComparison(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	insertSwap(t, db, swapRow{block: 100, txHash: "0xaa"})
	insertSwap(t, db, swapRow{block: 101, txHash: "0xbb"})
	insertSwap(t, db, swapRow{block: 102, txHash: "0xcc"})

	rows, err := Execute(ctx, db, mustParse(t,
		`SELECT block_number, tx_hash FROM swap_events WHERE tx_hash > '0xbb'`))
	require.NoError(t, err, "ordering comparisons on text columns must not be cast to numeric")
	require.Len(t, rows, 1)
	assert.Equal(t, "0xcc", fmt.Sprintf("%v", rows[0]["tx_hash"]))
}

// TestExecute_TimestampColumnComparison is the other type the blanket
// ::numeric cast made unqueryable.
func TestExecute_TimestampColumnComparison(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	seedBlocks(t, db, 100, 104) // block_timestamp = seedEpoch + block seconds

	cutoff := seedEpoch.Add(102 * time.Second).Format(time.RFC3339)
	rows, err := Execute(ctx, db, mustParse(t,
		`SELECT block_number FROM swap_events WHERE block_timestamp > '`+cutoff+`'`))
	require.NoError(t, err)
	assert.Equal(t, []string{"103", "104"}, blockNumbersOf(t, rows))
}

// TestExecute_LiteralTypeMismatches proves the executor refuses comparisons
// Postgres would either reject with a driver-level error or, worse, coerce
// into something surprising — and that it says which column and why.
func TestExecute_LiteralTypeMismatches(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	seedBlocks(t, db, 100, 101)

	cases := []struct {
		name    string
		sql     string
		wantMsg string
	}{
		{
			name:    "number against a text column",
			sql:     `SELECT block_number FROM swap_events WHERE pool_address = 5`,
			wantMsg: "pool_address",
		},
		{
			name:    "number against a timestamp column",
			sql:     `SELECT block_number FROM swap_events WHERE block_timestamp > 5`,
			wantMsg: "block_timestamp",
		},
		{
			name:    "non-numeric string against a numeric column",
			sql:     `SELECT block_number FROM swap_events WHERE tick > 'abc'`,
			wantMsg: "tick",
		},
		{
			name:    "fractional literal against an integer column",
			sql:     `SELECT block_number FROM swap_events WHERE tick > 1.5`,
			wantMsg: "whole number",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Execute(ctx, db, mustParse(t, tc.sql))
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantMsg, "got: %v", err)
		})
	}
}

// TestExecute_QuotedNumberAgainstNumericColumnWorks is the case that must
// *not* be refused: a numeric column compared with a quoted literal is
// exactly what the cast is for.
func TestExecute_QuotedNumberAgainstNumericColumnWorks(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	seedBlocks(t, db, 100, 104)

	rows, err := Execute(ctx, db, mustParse(t,
		`SELECT block_number FROM swap_events WHERE block_number >= '103'`))
	require.NoError(t, err)
	assert.Equal(t, []string{"103", "104"}, blockNumbersOf(t, rows))
}

// TestExecute_DoesNotTrustItsQuery is the reason Execute validates
// identifiers itself instead of assuming Parse produced them. Query is an
// exported struct: any caller can build one by hand, and the tokenizer's
// character rules are then no defense at all. Column names cannot be bind
// parameters — Postgres would bind them as string values rather than splice
// them into the statement's structure — so validation is the entire defense.
func TestExecute_DoesNotTrustItsQuery(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	seedBlocks(t, db, 100, 101)

	cases := []struct {
		name string
		q    *Query
	}{
		{
			name: "injected select column",
			q: &Query{
				Columns: []string{"block_number FROM swap_events; DROP TABLE swap_events; --"},
				Table:   "swap_events",
			},
		},
		{
			name: "injected filter column",
			q: &Query{
				Columns: []string{"*"},
				Table:   "swap_events",
				Filters: []Filter{{
					Column:  "block_number = 100 OR TRUE; DROP TABLE swap_events; --",
					Op:      OpEq,
					Value:   "x",
					Literal: LiteralString,
				}},
			},
		},
		{
			name: "star mixed with a real column",
			q: &Query{
				Columns: []string{"*", "block_number"},
				Table:   "swap_events",
			},
		},
		{
			name: "no columns at all",
			q:    &Query{Columns: nil, Table: "swap_events"},
		},
		{
			name: "operator outside the defined set",
			q: &Query{
				Columns: []string{"block_number"},
				Table:   "swap_events",
				Filters: []Filter{{Column: "block_number", Op: Op(99), Value: "100", Literal: LiteralNumber}},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Execute(ctx, db, tc.q)
			require.Error(t, err)
		})
	}

	// Nothing above may have reached the database.
	var rows int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT count(*) FROM swap_events").Scan(&rows),
		"swap_events must still exist")
	assert.Equal(t, 2, rows)
}

// TestExecute_RejectsUnsupportedTable keeps the executor scoped to the one
// table it knows the shape of.
func TestExecute_RejectsUnsupportedTable(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	_, err := Execute(ctx, db, mustParse(t, `SELECT block_number FROM blocks`))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "blocks")
}

// TestExecute_SelectStarReturnsEveryColumnAndKeepsNumericPrecision covers
// the '*' expansion. NUMERIC columns come back as text on purpose: a Uniswap
// sqrt_price_x96 is far too large for a float64, and going anywhere near one
// would corrupt the value silently.
func TestExecute_SelectStarReturnsEveryColumnAndKeepsNumericPrecision(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	const bigAmount = "-123456789012345678901234567890.5"
	insertSwap(t, db, swapRow{block: 100, amount0: bigAmount})

	rows, err := Execute(ctx, db, mustParse(t, `SELECT * FROM swap_events`))
	require.NoError(t, err)
	require.Len(t, rows, 1)

	for _, col := range []string{
		"id", "block_number", "block_hash", "parent_hash", "log_index", "tx_hash",
		"pool_address", "sender", "amount0", "amount1", "sqrt_price_x96", "tick",
		"liquidity", "block_timestamp", "ingested_at", "confidence", "status",
	} {
		assert.Contains(t, rows[0], col, "SELECT * must return every swap_events column")
	}
	assert.Equal(t, bigAmount, fmt.Sprintf("%v", rows[0]["amount0"]),
		"a NUMERIC must survive the round trip digit for digit")
	assert.Equal(t, "79228162514264337593543950336", fmt.Sprintf("%v", rows[0]["sqrt_price_x96"]))
}

// TestExecute_OrdersByBlockThenLogIndex pins the ordering the result set is
// always returned in, seeding the rows out of order so the assertion cannot
// pass by accident of insertion order.
func TestExecute_OrdersByBlockThenLogIndex(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	insertSwap(t, db, swapRow{block: 101, logIndex: 2})
	insertSwap(t, db, swapRow{block: 100, logIndex: 7})
	insertSwap(t, db, swapRow{block: 101, logIndex: 0})
	insertSwap(t, db, swapRow{block: 100, logIndex: 1})

	rows, err := Execute(ctx, db, mustParse(t, `SELECT block_number, log_index FROM swap_events`))
	require.NoError(t, err)
	var got []string
	for _, r := range rows {
		got = append(got, fmt.Sprintf("%v/%v", r["block_number"], r["log_index"]))
	}
	assert.Equal(t, []string{"100/1", "100/7", "101/0", "101/2"}, got)
}

// TestExecute_EmptyResultIsAnEmptySliceNotNil mirrors
// store.TableAsOfBlock: "nothing matched" and "the query failed" must not
// look alike to a caller that only checks len().
func TestExecute_EmptyResultIsAnEmptySliceNotNil(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	seedBlocks(t, db, 100, 101)

	rows, err := Execute(ctx, db, mustParse(t,
		`SELECT block_number FROM swap_events WHERE pool_address = '0xnothing'`))
	require.NoError(t, err)
	assert.NotNil(t, rows)
	assert.Empty(t, rows)
}

// TestExecute_RowCapIsEnforcedRatherThanTruncated exercises the hard bound on
// a result set. swap_events grows continuously and this layer is about to sit
// behind an HTTP endpoint, so an unbounded SELECT is a way to run the server
// out of memory. Truncating silently is not an option either: a caller cannot
// tell a truncated answer from a complete one, so a short result set is a
// wrong answer. Exactly MaxRows must still succeed — a cap that also refuses
// the largest legal result would be a different bug.
func TestExecute_RowCapIsEnforcedRatherThanTruncated(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	// One statement, so seeding ten thousand rows stays fast.
	insertGeneratedRows := func(from, to int) {
		t.Helper()
		_, err := db.ExecContext(ctx, `
			INSERT INTO swap_events
			  (block_number, block_hash, parent_hash, log_index, tx_hash, pool_address,
			   sender, amount0, amount1, sqrt_price_x96, tick, liquidity, block_timestamp)
			SELECT g, '0xcap' || g, '0xcap' || (g - 1), 0, '0xtx' || g, '0xpool', '0xsender',
			       1, -1, 1, 0, 1, now()
			FROM generate_series($1::bigint, $2::bigint) AS g
		`, from, to)
		require.NoError(t, err)
	}

	insertGeneratedRows(1, MaxRows)
	rows, err := Execute(ctx, db, mustParse(t, `SELECT block_number FROM swap_events`))
	require.NoError(t, err, "a result set of exactly MaxRows is within the cap")
	assert.Len(t, rows, MaxRows)

	insertGeneratedRows(MaxRows+1, MaxRows+1)
	_, err = Execute(ctx, db, mustParse(t, `SELECT block_number FROM swap_events`))
	require.Error(t, err, "one row over the cap must be reported, never silently dropped")
	assert.ErrorIs(t, err, ErrTooManyRows)
	assert.Contains(t, err.Error(), strconv.Itoa(MaxRows), "the message must say what the cap is")

	// The rows are still there; the cap is a limit on what one query returns,
	// not on what the ledger stores.
	var stored int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT count(*) FROM swap_events").Scan(&stored))
	assert.Equal(t, MaxRows+1, stored)
}

// evolutionSchema is the throwaway Postgres schema the schema-evolution test
// does its DDL in. It is dropped at the end of the test and re-dropped at the
// start of the next run, so a killed test run cannot leave anything behind.
const evolutionSchema = "query_evolution_test"

// openEvolutionDB builds a private copy of swap_events in a throwaway schema
// and returns a pool whose sessions resolve the bare name `swap_events` to
// that copy rather than to the real table.
//
// # Why not the rollback pattern task 8 used
//
// internal/store/schema_evolution_test.go keeps the shared database clean by
// doing its ALTER inside a *sql.Tx and rolling back — Postgres has
// transactional DDL, so nothing survives. That pattern cannot be used here,
// and not merely as a matter of taste: Execute takes a *sql.DB, so it runs on
// whatever connection the pool hands it, and uncommitted DDL is invisible to
// every other connection (while the ACCESS EXCLUSIVE lock it holds would make
// any other connection's read of swap_events block until the transaction
// ended).
//
// Pinning the pool to one connection with SetMaxOpenConns(1) and issuing a
// raw BEGIN does not rescue it either. That was tried and measured: pgx's
// database/sql driver discards a connection that is returned to the pool
// while a transaction is open, so the next statement arrives on a *new*
// backend in autocommit — pg_backend_pid() differs across the BEGIN, and the
// DDL commits for real. There is no way to hold an open transaction across
// separate *sql.DB calls.
//
// # What this does instead
//
// The DDL is real and committed, but it happens to a clone of swap_events
// living in its own schema, which is dropped afterwards. The real table is
// never altered, not even transiently — a stronger guarantee than a rollback,
// which does touch the real table for the duration of the transaction.
//
// The search_path is set through the DSN rather than with a SET statement, so
// it is applied in the startup packet of every connection the pool opens. A
// SET would be lost the moment database/sql replaced a connection, and losing
// it would silently redirect this test's ALTER TABLE onto the real
// swap_events. current_schema() is asserted below rather than assumed, for
// the same reason.
func openEvolutionDB(t *testing.T, db *sql.DB) *sql.DB {
	t.Helper()
	ctx := context.Background()

	for _, stmt := range []string{
		fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE", evolutionSchema),
		fmt.Sprintf("CREATE SCHEMA %s", evolutionSchema),
		// LIKE ... INCLUDING ALL copies the real table's columns, types,
		// defaults and constraints, so the clone cannot drift from the
		// migration the way a hand-retyped CREATE TABLE would. (Its id default
		// still draws from the original sequence, which advances by the few
		// rows seeded here — the only trace this test leaves anywhere, and an
		// invisible one, since ids are opaque.)
		fmt.Sprintf("CREATE TABLE %s.swap_events (LIKE public.swap_events INCLUDING ALL)", evolutionSchema),
	} {
		_, err := db.ExecContext(ctx, stmt)
		require.NoError(t, err, stmt)
	}
	t.Cleanup(func() {
		_, err := db.ExecContext(context.Background(),
			fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE", evolutionSchema))
		require.NoError(t, err)
	})

	dsn := os.Getenv("TEST_DATABASE_URL")
	separator := "?"
	if strings.Contains(dsn, "?") {
		separator = "&"
	}
	evo, err := sql.Open("pgx", dsn+separator+"search_path="+evolutionSchema)
	require.NoError(t, err)
	t.Cleanup(func() { _ = evo.Close() })

	var current string
	require.NoError(t, evo.QueryRowContext(ctx, "SELECT current_schema()").Scan(&current))
	require.Equal(t, evolutionSchema, current,
		"this pool must resolve swap_events to the throwaway schema; if it resolves to public, "+
			"the DDL below would alter the real table")
	return evo
}

// forceStaleSchema plants a known-out-of-date schema in the cache, so a test
// can prove the code recovers from staleness rather than merely never being
// stale. It reaches into the cache directly because the test lives in the
// same package; there is no production path that writes an old schema back.
func forceStaleSchema(t *testing.T, db *sql.DB, stale *tableSchema) {
	t.Helper()
	schemaCacheMu.Lock()
	defer schemaCacheMu.Unlock()
	schemaCache[db] = stale
}

// TestExecute_SeesColumnsAddedBySchemaEvolution is the executor's half of the
// project's schema-evolution capability. store.AddColumn widens swap_events
// at runtime; if this package worked from a hardcoded column list, `SELECT *`
// would return 17 of 18 columns afterwards with no error and no warning — a
// result set that looks complete and is not. That is the same defect as
// silently truncating a result set, which this package refuses on exactly the
// same reasoning.
//
// Both recovery paths are exercised separately, each from a deliberately
// stale cache:
//
//   - a *named* column the cache has not heard of is a miss, which re-reads
//     the catalog before refusing the query;
//   - `SELECT *` names nothing that could miss, so it re-reads
//     unconditionally.
//
// The ALTER TABLE is issued directly rather than through store.AddColumn:
// internal/query must not import internal/store. What is being tested is that
// this package tracks the catalog, and the catalog does not care who wrote to
// it. The types used are the ones AddColumn can create (NUMERIC, BOOLEAN),
// plus one it cannot (JSONB) to pin the unsupported-type behaviour.
func TestExecute_SeesColumnsAddedBySchemaEvolution(t *testing.T) {
	db := openTestDB(t) // holds the cross-package lock for the whole test
	ctx := context.Background()

	evo := openEvolutionDB(t, db)
	insertSwap(t, evo, swapRow{block: 100})
	insertSwap(t, evo, swapRow{block: 101})

	// Warm the cache before the schema changes, and keep the warmed copy: it
	// is the "stale" picture the recovery paths have to cope with.
	_, err := Execute(ctx, evo, mustParse(t, `SELECT block_number FROM swap_events`))
	require.NoError(t, err)
	stale, err := cachedSchema(ctx, evo, "swap_events")
	require.NoError(t, err)
	require.NotContains(t, stale.byName, "usd_value", "the cache must genuinely predate the new column")

	for _, ddl := range []string{
		"ALTER TABLE swap_events ADD COLUMN usd_value NUMERIC",
		"ALTER TABLE swap_events ADD COLUMN is_flagged BOOLEAN",
		"ALTER TABLE swap_events ADD COLUMN payload JSONB",
	} {
		_, err = evo.ExecContext(ctx, ddl)
		require.NoError(t, err, ddl)
	}
	// Append a row carrying the new columns rather than back-filling the old
	// ones: swap_events is append-only apart from confidence and status.
	_, err = evo.ExecContext(ctx, `
		INSERT INTO swap_events
		  (block_number, block_hash, parent_hash, log_index, tx_hash, pool_address,
		   sender, amount0, amount1, sqrt_price_x96, tick, liquidity, block_timestamp,
		   usd_value, is_flagged, payload)
		VALUES (102, '0xblock102-canonical', '0xblock101', 0, '0xtx102', '0xpool', '0xsender',
		        100, -100, 1, 0, 1000, now(), 5000, true, '{"note":"evolved"}'::jsonb)
	`)
	require.NoError(t, err)

	t.Run("a named column and a filter on it recover from a stale cache", func(t *testing.T) {
		forceStaleSchema(t, evo, stale)

		rows, err := Execute(ctx, evo, mustParse(t,
			`SELECT block_number, usd_value FROM swap_events WHERE usd_value > 1000`))
		require.NoError(t, err, "a column added at runtime must be selectable and filterable without a restart")
		require.Len(t, rows, 1, "only the appended row has a usd_value; NULL does not satisfy > 1000")
		assert.Equal(t, "102", fmt.Sprintf("%v", rows[0]["block_number"]))
		assert.Equal(t, "5000", fmt.Sprintf("%v", rows[0]["usd_value"]))
	})

	t.Run("SELECT * refuses to drop the new columns", func(t *testing.T) {
		forceStaleSchema(t, evo, stale)

		rows, err := Execute(ctx, evo, mustParse(t, `SELECT * FROM swap_events`))
		require.NoError(t, err)
		require.Len(t, rows, 3)
		for _, col := range []string{"usd_value", "is_flagged", "payload"} {
			assert.Containsf(t, rows[0], col,
				"SELECT * must not silently omit %q just because the schema changed after the cache was filled", col)
		}
		assert.Equal(t, "5000", fmt.Sprintf("%v", rows[2]["usd_value"]))
		assert.Nil(t, rows[0]["usd_value"], "rows appended before the column exists carry NULL")
	})

	t.Run("a boolean column added at runtime is filterable", func(t *testing.T) {
		forceStaleSchema(t, evo, stale)

		rows, err := Execute(ctx, evo, mustParse(t,
			`SELECT block_number FROM swap_events WHERE is_flagged = 'true'`))
		require.NoError(t, err)
		assert.Equal(t, []string{"102"}, blockNumbersOf(t, rows))

		// The grammar has no true/false keywords, so the quoted form above is
		// the only one; a bare number is refused before any SQL is built.
		_, err = Execute(ctx, evo, mustParse(t,
			`SELECT block_number FROM swap_events WHERE is_flagged = 1`))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "is_flagged")
		assert.Contains(t, err.Error(), "'true'")
	})

	t.Run("a column whose type has no comparison rules is selectable but not filterable", func(t *testing.T) {
		forceStaleSchema(t, evo, stale)

		rows, err := Execute(ctx, evo, mustParse(t, `SELECT block_number, payload FROM swap_events`))
		require.NoError(t, err, "reading a value needs no type knowledge, so it must still be selectable")
		require.Len(t, rows, 3)

		_, err = Execute(ctx, evo, mustParse(t,
			`SELECT block_number FROM swap_events WHERE payload = 'x'`))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "payload")
		assert.Contains(t, err.Error(), "jsonb", "the message must name the type it cannot compare")
	})

	t.Run("a genuinely unknown column is still an error after the refresh", func(t *testing.T) {
		forceStaleSchema(t, evo, stale)

		_, err := Execute(ctx, evo, mustParse(t,
			`SELECT block_number FROM swap_events WHERE still_not_a_column = 1`))
		require.Error(t, err, "re-reading the catalog must not turn an unknown column into a pass")
		assert.Contains(t, err.Error(), "still_not_a_column")
	})

	// The catalog is followed back down as well as up: drop the column again
	// and the executor must stop offering it rather than serving a name that
	// no longer exists.
	_, err = evo.ExecContext(ctx, "ALTER TABLE swap_events DROP COLUMN usd_value")
	require.NoError(t, err)

	_, err = Execute(ctx, evo, mustParse(t, `SELECT usd_value FROM swap_events`))
	require.Error(t, err, "once the column is gone the executor must stop offering it")
	assert.Contains(t, err.Error(), "usd_value")

	rows, err := Execute(ctx, evo, mustParse(t, `SELECT * FROM swap_events`))
	require.NoError(t, err)
	require.NotEmpty(t, rows)
	assert.NotContains(t, rows[0], "usd_value", "SELECT * must follow the catalog back down too")

	// Nothing above touched the real table. This is the assertion that makes
	// the whole throwaway-schema apparatus worth it.
	var lingering int
	require.NoError(t, db.QueryRowContext(ctx, `
		SELECT count(*) FROM information_schema.columns
		WHERE table_schema = 'public' AND table_name = 'swap_events'
		  AND column_name IN ('usd_value', 'is_flagged', 'payload')
	`).Scan(&lingering))
	assert.Zero(t, lingering, "the real swap_events must be exactly as it was before this test ran")

	var realColumns int
	require.NoError(t, db.QueryRowContext(ctx, `
		SELECT count(*) FROM information_schema.columns
		WHERE table_schema = 'public' AND table_name = 'swap_events'
	`).Scan(&realColumns))
	assert.Equal(t, 17, realColumns, "the real swap_events still has exactly the 17 columns the migrations define")
}

// TestExecute_NarrowingUnderTheCapStillWorks makes the cap's error
// actionable: the advice in it ("filter, or lower the AS OF height") has to
// actually work.
func TestExecute_NarrowingUnderTheCapStillWorks(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	seedBlocks(t, db, 1, 20)

	rows, err := Execute(ctx, db, mustParse(t, `SELECT block_number FROM swap_events AS OF 5`))
	require.NoError(t, err)
	assert.Len(t, rows, 5)
}

// Addresses are stored checksummed and hashes lowercase, so a filter written in
// another hex case must still match rather than answering with nothing.
func TestExecute_HexFiltersIgnoreCase(t *testing.T) {
	db := openTestDB(t)
	const (
		pool   = "0x88e6A0c2dDD26FEEb64F039a2c41296FcB3f5640"
		sender = "0xE592427A0AEce92De3Edee1F18E0157C05861564"
		txHash = "0xab12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12"
		block  = "0xcd56ef7890abcd56ef7890abcd56ef7890abcd56ef7890abcd56ef7890abcd56"
		parent = "0xef90abcd12ef90abcd12ef90abcd12ef90abcd12ef90abcd12ef90abcd12ef90"
	)
	insertSwap(t, db, swapRow{block: 1, pool: pool, sender: sender, txHash: txHash,
		blockHash: block, parentHash: parent})
	insertSwap(t, db, swapRow{block: 2})

	for column, stored := range map[string]string{
		"pool_address": pool, "sender": sender, "tx_hash": txHash,
		"block_hash": block, "parent_hash": parent,
	} {
		upper := "0x" + strings.ToUpper(stored[2:])
		for _, value := range []string{stored, strings.ToLower(stored), upper, strings.ToUpper(stored)} {
			for op, want := range map[string]string{"=": "1", "!=": "2"} {
				sqlText := fmt.Sprintf("SELECT block_number FROM swap_events WHERE %s %s '%s'", column, op, value)
				rows, err := Execute(context.Background(), db, mustParse(t, sqlText))
				require.NoError(t, err, sqlText)
				assert.Equal(t, []string{want}, blockNumbersOf(t, rows), sqlText)
			}
		}
	}
}
