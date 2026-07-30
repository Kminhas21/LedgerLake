package views

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// blockTS mirrors insertSwap's default timestamp derivation (epoch
// 2024-01-01 00:00:00 UTC, plus one minute per block number), so a test can
// place a view_output window relative to a block number without having to
// read the swap row back first.
func blockTS(block uint64) time.Time {
	return time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(block) * time.Minute)
}

// viewOutputRow is one seeded view_output row for this file's tests. Zero
// fields get sensible defaults, mirroring swapRow/insertSwap above.
type viewOutputRow struct {
	viewName    string
	version     int
	windowStart time.Time
	windowEnd   time.Time
	value       string
}

func insertViewOutput(t *testing.T, db *sql.DB, r viewOutputRow) {
	t.Helper()
	if r.version == 0 {
		r.version = 1
	}
	if r.value == "" {
		r.value = "0"
	}
	_, err := db.ExecContext(context.Background(), `
		INSERT INTO view_output (view_name, version, window_start, window_end, value)
		VALUES ($1, $2, $3, $4, $5::numeric)
	`, r.viewName, r.version, r.windowStart, r.windowEnd, r.value)
	require.NoError(t, err)
}

func countViewOutput(t *testing.T, db *sql.DB, viewName string) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRowContext(context.Background(),
		"SELECT count(*) FROM view_output WHERE view_name = $1", viewName).Scan(&n))
	return n
}

// TestInvalidateOverlapping_UsesFullRangeNotJustEndpoints is the direct
// regression test for the brief's core bug: it bounded the deletion by
// reading MIN(block_timestamp) from the row at block_number=fromBlock and
// MAX(block_timestamp) from the row at block_number=toBlock. Here neither
// endpoint (100 or 105) has a swap of its own -- only block 102, strictly
// between them, does -- so the brief's version would read two NULLs, the
// WHERE clause would evaluate to NULL for every row, and the DELETE would
// silently remove nothing despite block 102 genuinely needing invalidation.
func TestInvalidateOverlapping_UsesFullRangeNotJustEndpoints(t *testing.T) {
	db := openTestViews(t)
	insertSwap(t, db, swapRow{block: 102})

	insertViewOutput(t, db, viewOutputRow{
		viewName:    "rolling_volume",
		windowStart: blockTS(102).Add(-30 * time.Second),
		windowEnd:   blockTS(102).Add(30 * time.Second),
	})

	var n int
	withTx(t, db, func(tx *sql.Tx) error {
		var err error
		n, err = InvalidateOverlapping(context.Background(), tx, "rolling_volume", 100, 105)
		return err
	})

	assert.Equal(t, 1, n, "block 102's window must be found even though blocks 100 and 105 (the range endpoints) carry no swaps of their own")
	assert.Equal(t, 0, countViewOutput(t, db, "rolling_volume"))
}

// TestInvalidateOverlapping_RemovesOverlappingLeavesJustOutside asserts both
// halves the task calls for: a window inside the reorged range is removed,
// and windows placed just outside either edge survive untouched.
func TestInvalidateOverlapping_RemovesOverlappingLeavesJustOutside(t *testing.T) {
	db := openTestViews(t)
	insertSwap(t, db, swapRow{block: 100})
	insertSwap(t, db, swapRow{block: 105})
	// swap_events now bounds the reorged range to [blockTS(100), blockTS(105)].

	insertViewOutput(t, db, viewOutputRow{
		viewName: "rolling_volume", version: 1,
		windowStart: blockTS(102), windowEnd: blockTS(103),
	})
	insertViewOutput(t, db, viewOutputRow{ // window_end strictly before the range: no overlap
		viewName: "rolling_volume", version: 1,
		windowStart: blockTS(90), windowEnd: blockTS(100).Add(-time.Second),
	})
	insertViewOutput(t, db, viewOutputRow{ // window_start strictly after the range: no overlap
		viewName: "rolling_volume", version: 1,
		windowStart: blockTS(105).Add(time.Second), windowEnd: blockTS(110),
	})

	var n int
	withTx(t, db, func(tx *sql.Tx) error {
		var err error
		n, err = InvalidateOverlapping(context.Background(), tx, "rolling_volume", 100, 105)
		return err
	})

	assert.Equal(t, 1, n)
	assert.Equal(t, 2, countViewOutput(t, db, "rolling_volume"), "the two windows placed just outside the range must survive")
}

// TestInvalidateOverlapping_EmptyRangeIsANoOp is the brief's own scenario,
// corrected: a reorged range whose blocks carry no swaps at all invalidates
// nothing and returns 0 with no error -- a real no-op, not the accidental
// NULL-comparison no-op defect 1 described.
func TestInvalidateOverlapping_EmptyRangeIsANoOp(t *testing.T) {
	db := openTestViews(t)
	insertViewOutput(t, db, viewOutputRow{
		viewName: "rolling_volume", windowStart: blockTS(102), windowEnd: blockTS(103),
	})

	var n int
	withTx(t, db, func(tx *sql.Tx) error {
		var err error
		n, err = InvalidateOverlapping(context.Background(), tx, "rolling_volume", 100, 105)
		return err
	})

	assert.Equal(t, 0, n)
	assert.Equal(t, 1, countViewOutput(t, db, "rolling_volume"), "no swap_events rows exist in [100,105]; the seeded row must survive")
}

// TestInvalidateOverlapping_ReturnedCountMatchesRowsDeleted pins the
// caller-facing contract from defect 4: the returned count is not a stand-in
// or an estimate, it is exactly how many rows the DELETE removed.
func TestInvalidateOverlapping_ReturnedCountMatchesRowsDeleted(t *testing.T) {
	db := openTestViews(t)
	insertSwap(t, db, swapRow{block: 100})
	insertSwap(t, db, swapRow{block: 105})

	for _, start := range []time.Time{blockTS(101), blockTS(102), blockTS(103)} {
		insertViewOutput(t, db, viewOutputRow{
			viewName: "rolling_volume", windowStart: start, windowEnd: start.Add(time.Minute),
		})
	}
	insertViewOutput(t, db, viewOutputRow{ // outside the range
		viewName: "rolling_volume", windowStart: blockTS(200), windowEnd: blockTS(201),
	})

	var n int
	withTx(t, db, func(tx *sql.Tx) error {
		var err error
		n, err = InvalidateOverlapping(context.Background(), tx, "rolling_volume", 100, 105)
		return err
	})

	assert.Equal(t, 3, n)
	assert.Equal(t, 1, countViewOutput(t, db, "rolling_volume"), "the returned count and the surviving row count must agree")
}

// TestInvalidateOverlapping_DifferentViewNameUntouched proves the deletion
// is scoped to the named view: a same-window row belonging to another view
// survives.
func TestInvalidateOverlapping_DifferentViewNameUntouched(t *testing.T) {
	db := openTestViews(t)
	insertSwap(t, db, swapRow{block: 100})
	insertSwap(t, db, swapRow{block: 105})

	insertViewOutput(t, db, viewOutputRow{viewName: "rolling_volume", windowStart: blockTS(102), windowEnd: blockTS(103)})
	insertViewOutput(t, db, viewOutputRow{viewName: "price", windowStart: blockTS(102), windowEnd: blockTS(103)})

	var n int
	withTx(t, db, func(tx *sql.Tx) error {
		var err error
		n, err = InvalidateOverlapping(context.Background(), tx, "rolling_volume", 100, 105)
		return err
	})

	assert.Equal(t, 1, n)
	assert.Equal(t, 0, countViewOutput(t, db, "rolling_volume"))
	assert.Equal(t, 1, countViewOutput(t, db, "price"), "a different view_name must be untouched")
}

// TestInvalidateOverlapping_RemovesAllVersionsOfTheView pins ruling 3: a
// reorg invalidates the underlying swap_events data every version of a view
// was computed from, so an overlapping window is removed for every
// registered version, canary and live alike -- not just whichever version
// happens to be live.
func TestInvalidateOverlapping_RemovesAllVersionsOfTheView(t *testing.T) {
	db := openTestViews(t)
	insertSwap(t, db, swapRow{block: 100})
	insertSwap(t, db, swapRow{block: 105})

	insertViewOutput(t, db, viewOutputRow{viewName: "rolling_volume", version: 1, windowStart: blockTS(102), windowEnd: blockTS(103)})
	insertViewOutput(t, db, viewOutputRow{viewName: "rolling_volume", version: 2, windowStart: blockTS(102), windowEnd: blockTS(103).Add(time.Second)})

	var n int
	withTx(t, db, func(tx *sql.Tx) error {
		var err error
		n, err = InvalidateOverlapping(context.Background(), tx, "rolling_volume", 100, 105)
		return err
	})

	assert.Equal(t, 2, n, "a reorg invalidates the shared input every version was computed from, not one version in isolation")
	assert.Equal(t, 0, countViewOutput(t, db, "rolling_volume"))
}

// TestInvalidateOverlapping_FindsTimestampsRegardlessOfOrphanedStatus pins
// the ordering decision from defect 2. store.MarkOrphaned relabels affected
// swap_events rows to status='orphaned' but never deletes them, and this
// project's only caller (chain.Pipeline) calls InvalidateOverlapping after
// MarkOrphaned, inside the same transaction. The timestamp lookup must not
// filter on status, or a reorg's own orphaning would blind it to the exact
// range it needs to invalidate.
func TestInvalidateOverlapping_FindsTimestampsRegardlessOfOrphanedStatus(t *testing.T) {
	db := openTestViews(t)
	insertSwap(t, db, swapRow{block: 100, status: "orphaned"})
	insertSwap(t, db, swapRow{block: 105, status: "orphaned"})

	insertViewOutput(t, db, viewOutputRow{viewName: "rolling_volume", windowStart: blockTS(102), windowEnd: blockTS(103)})

	var n int
	withTx(t, db, func(tx *sql.Tx) error {
		var err error
		n, err = InvalidateOverlapping(context.Background(), tx, "rolling_volume", 100, 105)
		return err
	})

	assert.Equal(t, 1, n, "rows already relabeled 'orphaned' must still contribute their timestamps to the range")
	assert.Equal(t, 0, countViewOutput(t, db, "rolling_volume"))
}

// TestInvalidateOverlapping_RejectsInvertedRange mirrors the guard
// store.MarkOrphaned applies to the same shape of input.
func TestInvalidateOverlapping_RejectsInvertedRange(t *testing.T) {
	db := openTestViews(t)
	err := withTxErr(db, func(tx *sql.Tx) error {
		_, err := InvalidateOverlapping(context.Background(), tx, "rolling_volume", 105, 100)
		return err
	})
	require.Error(t, err)
}

// TestInvalidateAllOverlapping_CoversEveryViewWithOutput proves the
// pipeline-facing entry point invalidates overlapping windows across every
// view that has produced output, not just one named view -- chain.Pipeline
// has no reason to know view_name strings, so this is what it actually
// calls.
func TestInvalidateAllOverlapping_CoversEveryViewWithOutput(t *testing.T) {
	db := openTestViews(t)
	insertSwap(t, db, swapRow{block: 100})
	insertSwap(t, db, swapRow{block: 105})

	insertViewOutput(t, db, viewOutputRow{viewName: "rolling_volume", windowStart: blockTS(102), windowEnd: blockTS(103)})
	insertViewOutput(t, db, viewOutputRow{viewName: "price", windowStart: blockTS(102), windowEnd: blockTS(103)})
	insertViewOutput(t, db, viewOutputRow{viewName: "ohlc_1m", windowStart: blockTS(200), windowEnd: blockTS(201)}) // outside the range

	var n int
	withTx(t, db, func(tx *sql.Tx) error {
		var err error
		n, err = InvalidateAllOverlapping(context.Background(), tx, 100, 105)
		return err
	})

	assert.Equal(t, 2, n, "both rolling_volume and price had one overlapping window each")
	assert.Equal(t, 0, countViewOutput(t, db, "rolling_volume"))
	assert.Equal(t, 0, countViewOutput(t, db, "price"))
	assert.Equal(t, 1, countViewOutput(t, db, "ohlc_1m"), "a window outside the range, in a third view, must survive")
}
