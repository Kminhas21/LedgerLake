package views

import (
	"context"
	"database/sql"
	"fmt"
)

// InvalidateOverlapping deletes every view_output row for one view whose
// window overlaps the block range [fromBlock, toBlock] a reorg just
// rewrote, and reports how many rows it removed.
//
// # Why discard instead of patch
//
// A rolling-volume bucket, a spot price, an OHLC candle -- every view this
// package computes is an aggregate over swap_events rows in some time
// window. When a reorg orphans the swaps in a block range, any window that
// aggregated over those blocks was computed from data that turned out not
// to be canonical. There is no cheap way to "subtract" the orphaned trades
// and "add" the replacement fork's trades from an already-computed
// SUM/AVG/OHLC -- that would mean re-deriving the computation's internal
// state, which is exactly what recomputing from swap_events already does.
// So the correct response to retroactively revised history is to throw the
// stale output away and let the next refresh pass recompute it from
// swap_events as it now stands, not to try to patch a number that might
// already be wrong in ways nothing here can detect.
//
// # Timestamp source and the ordering assumption it depends on
//
// The overlap test is bounded by swap_events.block_timestamp, not
// blocks.timestamp, and that choice is deliberate. store.MarkOrphaned
// relabels the affected swap_events rows to status='orphaned' but deletes
// the corresponding blocks rows outright (see internal/store/reorg_store.go).
// So by the time a reorg's transaction is done, blocks no longer has any
// row in [fromBlock, toBlock] to read a timestamp from -- but swap_events
// still does, because orphaning is a relabel, never a delete.
//
// The query below deliberately does not filter on swap_events.status. That
// is what makes it order-independent within the transaction: it reads the
// same timestamps whether it runs before or after MarkOrphaned has flipped
// those rows to 'orphaned'. This project's only caller (chain.Pipeline)
// still calls it after MarkOrphaned in both of its transactions, purely to
// keep the write order legible (orphan the ledger, then invalidate what was
// derived from it) -- not because correctness depends on it. The tests in
// recompute_test.go pin that call order.
//
// # Every version, deliberately
//
// The DELETE below filters on view_name only, not on (view_name, version).
// A canary version and the live version of the same view are both
// aggregates over the same underlying swap_events rows, just computed by
// (possibly) different SQL -- a reorg invalidates the *input* those
// computations shared, not one version's output in isolation. Scoping the
// delete to whichever version happens to be live would leave a canary
// version's windows silently stale, which is precisely the failure this
// function exists to prevent. So every version of the named view loses its
// overlapping windows together.
//
// # The empty-range case is a real no-op, not a bug wearing a no-op's face
//
// A block range that genuinely carries no swap_events rows (e.g. a block
// with zero Uniswap V3 swaps) has nothing for any view to have aggregated,
// so correctly invalidating nothing is the right answer. But that has to be
// reached by checking for it, not by relying on SQL's NULL-comparison rules
// to produce it by accident: `window_end >= NULL` and `window_start <=
// NULL` both evaluate to NULL, which is neither true nor false, so a naive
// WHERE clause built from MIN/MAX over an empty set silently matches zero
// rows regardless of whether the range actually needs invalidating. Making
// that check explicit (the `!minTS.Valid` branch below) means "nothing to
// invalidate" and "the query is broken" can never look identical again.
func InvalidateOverlapping(ctx context.Context, tx *sql.Tx, view string, fromBlock, toBlock uint64) (int, error) {
	if fromBlock > toBlock {
		return 0, fmt.Errorf("views: invalidate %s: fromBlock %d is after toBlock %d", view, fromBlock, toBlock)
	}

	// One aggregate over the whole span, not the two range *endpoints*. The
	// brief's version read MIN(block_timestamp) only from the row at
	// block_number = fromBlock and MAX(block_timestamp) only from the row at
	// block_number = toBlock; if either endpoint block happened to carry no
	// swaps (an ordinary occurrence -- plenty of blocks have zero Uniswap V3
	// activity), that MIN or MAX is NULL and the whole range check goes NULL
	// with it, so the DELETE would silently match nothing even when blocks
	// strictly between the endpoints have plenty of swaps whose windows
	// genuinely need invalidating. BETWEEN over the full range has no such
	// gap.
	var minTS, maxTS sql.NullTime
	err := tx.QueryRowContext(ctx, `
		SELECT MIN(block_timestamp), MAX(block_timestamp)
		FROM swap_events
		WHERE block_number BETWEEN $1 AND $2
	`, fromBlock, toBlock).Scan(&minTS, &maxTS)
	if err != nil {
		return 0, fmt.Errorf("views: invalidate %s: reading reorged block timestamps: %w", view, err)
	}
	if !minTS.Valid {
		// No swap_events rows at all in [fromBlock, toBlock]: nothing was
		// ever aggregated from this range, so there is nothing to
		// invalidate. This is the correct answer, reached by an explicit
		// check rather than by NULL propagation happening to produce zero
		// rows for the wrong reason (see the doc comment above).
		return 0, nil
	}

	res, err := tx.ExecContext(ctx, `
		DELETE FROM view_output
		WHERE view_name = $1
		  AND window_end   >= $2
		  AND window_start <= $3
	`, view, minTS.Time, maxTS.Time)
	if err != nil {
		return 0, fmt.Errorf("views: invalidate %s: %w", view, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("views: invalidate %s: rows affected: %w", view, err)
	}
	return int(n), nil
}

// InvalidateAllOverlapping invalidates overlapping windows for every view
// that has ever produced output, not just one named view.
//
// This, not InvalidateOverlapping, is what chain.Pipeline calls when it
// responds to a reorg. A reorg revises swap_events for a block range, and
// every view computed over that range is equally stale -- rolling_volume,
// price, ohlc_1m, and whatever else gets registered later -- not just
// whichever one a caller happens to name. internal/chain has no reason to
// know view_name strings; hardcoding this package's view names into the
// reorg path would leak an internal/views concept across a package boundary
// for no benefit, and would silently stop invalidating a new view kind the
// day someone adds one without also remembering to update chain.Pipeline.
//
// The set of views to invalidate is read from view_output itself (distinct
// view_name values), not from the materialized_views registry. A definition
// that is registered but has never produced output has nothing in
// view_output that could be stale, so there is nothing for this function to
// do for it either way -- reading the registry would just be extra work for
// the same answer, and would require this package's reorg path to reason
// about registration status it does not otherwise care about.
func InvalidateAllOverlapping(ctx context.Context, tx *sql.Tx, fromBlock, toBlock uint64) (int, error) {
	rows, err := tx.QueryContext(ctx, `SELECT DISTINCT view_name FROM view_output`)
	if err != nil {
		return 0, fmt.Errorf("views: invalidate all: listing view names: %w", err)
	}
	var names []string
	for rows.Next() {
		var name string
		if scanErr := rows.Scan(&name); scanErr != nil {
			rows.Close()
			return 0, fmt.Errorf("views: invalidate all: scanning view name: %w", scanErr)
		}
		names = append(names, name)
	}
	closeErr := rows.Close()
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("views: invalidate all: %w", err)
	}
	if closeErr != nil {
		return 0, fmt.Errorf("views: invalidate all: %w", closeErr)
	}

	total := 0
	for _, name := range names {
		n, err := InvalidateOverlapping(ctx, tx, name, fromBlock, toBlock)
		if err != nil {
			return 0, err
		}
		total += n
	}
	return total, nil
}
