package views

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"miniedge/blockchain/internal/testdb"
)

// testPool is the real Base WETH/USDC 0.05% pool this project indexes,
// matching internal/store's newTestSwapEvent fixture.
const testPool = "0xd0b53d9277642d899df5c87a3966a349a798f224"

// openTestViews opens TEST_DATABASE_URL, skipping the calling test cleanly
// if that variable is not set (project convention: a live-DB test never
// fails merely because no database is configured), takes the cross-package
// advisory lock, and truncates the tables this package's tests touch.
//
// It is the only place in this package that opens the database, mirroring
// internal/store's openTestStore and internal/query's openTestDB: `go test
// ./...` runs every package's tests as a separate process, and without the
// shared lock those processes would truncate shared tables out from under
// each other. See internal/testdb for the full explanation.
//
// This package deliberately does not import internal/store (mirroring
// internal/query's own choice, stated in its openTestDB comment) -- nothing
// here needs store's types, and seeding swap_events with plain INSERTs
// keeps that independence real rather than nominal.
func openTestViews(t *testing.T) *sql.DB {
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
		"TRUNCATE swap_events, materialized_views, view_output RESTART IDENTITY")
	require.NoError(t, err)
	return db
}

// withTx runs fn inside a transaction and commits it, failing the test on
// any error. Register/Promote/Rollback all take a *sql.Tx (mirroring
// internal/store's WithTx-based API), and every test in this package needs
// one.
func withTx(t *testing.T, db *sql.DB, fn func(tx *sql.Tx) error) {
	t.Helper()
	tx, err := db.BeginTx(context.Background(), nil)
	require.NoError(t, err)
	defer tx.Rollback() //nolint:errcheck // no-op once committed below
	require.NoError(t, fn(tx))
	require.NoError(t, tx.Commit())
}

// swapRow is one seeded swap_events row for this package's view-computation
// tests. Zero fields get sensible defaults from insertSwap, mirroring
// internal/query's swapRow/insertSwap, so a test only names what it is
// actually about.
type swapRow struct {
	block    uint64
	logIndex int
	pool     string
	amount0  string
	amount1  string
	sqrtPX96 string
	status   string // 'canonical' | 'orphaned'
	ts       time.Time
}

func insertSwap(t *testing.T, db *sql.DB, r swapRow) {
	t.Helper()
	if r.pool == "" {
		r.pool = testPool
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
	if r.status == "" {
		r.status = "canonical"
	}
	if r.ts.IsZero() {
		r.ts = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).
			Add(time.Duration(r.block) * time.Minute)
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
		fmt.Sprintf("0xtx%d-%d", r.block, r.logIndex), r.pool,
		r.amount0, r.amount1, r.sqrtPX96, r.ts, r.status)
	require.NoError(t, err)
}

// assertNumericEqual compares two Postgres NUMERIC-as-text values by
// parsed value rather than by exact string, so a test is not coupled to
// Postgres's trailing-zero display scale (e.g. "250000000000" vs
// "250000000000.000000000000000000000000" -- both are the same number).
func assertNumericEqual(t *testing.T, want, got string, msgAndArgs ...interface{}) {
	t.Helper()
	wantR, ok := new(big.Rat).SetString(want)
	require.Truef(t, ok, "test bug: %q does not parse as a number", want)
	gotR, ok := new(big.Rat).SetString(got)
	require.Truef(t, ok, "returned value %q does not parse as a number", got)
	assert.Truef(t, wantR.Cmp(gotR) == 0, "want %s, got %s: %v", want, got, msgAndArgs)
}

// definitionRow reads back the raw definition_hash and definition JSONB for
// one registered view version, for tests that check what Register actually
// persisted.
func definitionRow(t *testing.T, db *sql.DB, viewName string, version int) (hash string, def Definition) {
	t.Helper()
	var raw []byte
	require.NoError(t, db.QueryRowContext(context.Background(),
		"SELECT definition_hash, definition FROM materialized_views WHERE view_name = $1 AND version = $2",
		viewName, version).Scan(&hash, &raw))
	require.NoError(t, json.Unmarshal(raw, &def))
	return hash, def
}

// TestRegister_AssignsSequentialVersionsPerViewName proves the version
// numbering: the same view_name gets 1, then 2; a different view_name
// starts over at 1.
func TestRegister_AssignsSequentialVersionsPerViewName(t *testing.T) {
	db := openTestViews(t)

	var v1, v2, otherV1 int
	withTx(t, db, func(tx *sql.Tx) error {
		var err error
		v1, err = Register(context.Background(), tx, Definition{ViewName: "rolling_volume", Kind: "rolling_volume"})
		return err
	})
	withTx(t, db, func(tx *sql.Tx) error {
		var err error
		v2, err = Register(context.Background(), tx, Definition{ViewName: "rolling_volume", Kind: "rolling_volume"})
		return err
	})
	withTx(t, db, func(tx *sql.Tx) error {
		var err error
		otherV1, err = Register(context.Background(), tx, Definition{ViewName: "price", Kind: "price"})
		return err
	})

	assert.Equal(t, 1, v1)
	assert.Equal(t, 2, v2, "the second registration of the same view_name must be version 2, not restart at 1")
	assert.Equal(t, 1, otherV1, "a different view_name has its own version sequence")
}

// TestRegister_DefinitionRoundTripsThroughJSONB is the direct test for the
// defect where Register bound a Go struct straight into a JSONB
// placeholder ($3 = d) instead of json.Marshal-ing it first -- that fails
// at the database/sql layer before any row is ever written, so this test
// would fail immediately (not merely assert something vacuous) if the bug
// resurfaced.
func TestRegister_DefinitionRoundTripsThroughJSONB(t *testing.T) {
	db := openTestViews(t)
	d := Definition{
		ViewName: "ohlc_1m",
		Kind:     "ohlc",
		Params:   json.RawMessage(`{"pool":"0xd0b53d9277642d899df5c87a3966a349a798f224","bucket_minutes":1}`),
	}

	var version int
	withTx(t, db, func(tx *sql.Tx) error {
		var err error
		version, err = Register(context.Background(), tx, d)
		return err
	})

	_, got := definitionRow(t, db, "ohlc_1m", version)
	assert.Equal(t, d.ViewName, got.ViewName)
	assert.Equal(t, d.Kind, got.Kind)
	assert.JSONEq(t, string(d.Params), string(got.Params))
}

// TestDefinitionHash_StableAcrossCallsAndDiffersForDifferentDefinitions
// covers both halves of Hash()'s contract and specifically exercises the
// separator-collision defect: two definitions whose fields, if joined with
// "|", would produce the identical string must still hash to different
// values once Hash() stopped concatenating fields and started hashing a
// canonical serialization instead.
func TestDefinitionHash_StableAcrossCallsAndDiffersForDifferentDefinitions(t *testing.T) {
	d := Definition{ViewName: "price", Kind: "price", Params: json.RawMessage(`{"pool":"0xabc"}`)}
	assert.Equal(t, d.Hash(), d.Hash(), "hashing the same definition twice must be stable")

	other := Definition{ViewName: "ohlc_1m", Kind: "ohlc", Params: json.RawMessage(`{}`)}
	assert.NotEqual(t, d.Hash(), other.Hash(), "genuinely different definitions must hash differently")

	// "a|b" + "c" joins to "a|b|c|" under the old separator scheme, and so
	// does "a" + "b|c": both concatenate to the same string. Hash() must
	// tell them apart.
	collision1 := Definition{ViewName: "a|b", Kind: "c"}
	collision2 := Definition{ViewName: "a", Kind: "b|c"}
	assert.NotEqual(t, collision1.Hash(), collision2.Hash(),
		"fields containing the old '|' separator must not collide")
}

// TestStatusForPct_Bands drives every documented rollout band, including
// the boundary that reads as an off-by-one and is not: exactly
// InitialRolloutPct (10) is still 'canary', because that is the percentage
// Register already starts a version at and restating it is not a promotion.
//
// This is a pure function test with no database: internal/control derives
// the target status of every promotion from StatusForPct, and CASStatus
// writes whatever it is handed, so these boundaries are the single place
// the band definitions actually live.
func TestStatusForPct_Bands(t *testing.T) {
	cases := []struct {
		pct  int
		want Status
	}{
		{0, StatusCanary},
		{5, StatusCanary},
		{InitialRolloutPct, StatusCanary}, // == 10: still canary, not a promotion
		{11, StatusPromoting},
		{50, StatusPromoting},
		{99, StatusPromoting},
		{100, StatusLive},
	}
	for _, tc := range cases {
		assert.Equalf(t, tc.want, StatusForPct(tc.pct), "pct=%d", tc.pct)
	}
}

// TestKindNames_IsSortedAndCoversKnownKinds pins the stable ordering
// internal/api's RegisterView relies on for its 400 message: the same bad
// request must always produce byte-identical text, or the response is
// untestable and reads as a bug to whoever hits it.
func TestKindNames_IsSortedAndCoversKnownKinds(t *testing.T) {
	names := KindNames()
	assert.Equal(t, []string{"ohlc", "price", "rolling_volume"}, names)
	assert.Len(t, names, len(KnownKinds))
}

// withTxErr runs fn inside a transaction and returns fn's error without
// failing the test, for tests that assert a writer itself returns an error.
// It rolls back regardless, since no caller should have anything to commit
// when it returns an error.
func withTxErr(db *sql.DB, fn func(tx *sql.Tx) error) error {
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	return fn(tx)
}
