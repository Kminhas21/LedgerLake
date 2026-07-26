package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// MarkOrphaned handles the database side of a detected chain
// reorganization: it relabels the swap_events rows that belonged to the
// abandoned fork and removes the now-stale blocks rows covering the same
// height range. It returns how many swap_events rows were relabeled.
//
// swap_events rows are never deleted here, only relabeled to
// status='orphaned'. swap_events is an append-only ledger — keeping the
// old fork's rows (renamed, not erased) is what lets anyone later
// reconstruct exactly what the indexer saw before and after a reorg,
// instead of silently losing history the moment the chain reorganizes.
// The UNIQUE (block_hash, log_index) constraint means the new fork's
// rows, once re-ingested, coexist at the same block_number as the
// orphaned old-fork rows without conflicting.
//
// The blocks table has no such requirement: it is keyed by block_number
// alone (one row per height, see migrations/002_confidence_tier.up.sql),
// so once a height is known to belong to an abandoned fork its row is
// simply wrong. It is deleted outright to make room for the AppendBlock
// call that will follow once the new canonical chain is (re-)ingested.
//
// Base blocks reach 'finalized' confidence only once they are deep enough
// behind the chain tip that Base's own consensus guarantees them
// immutable — reorging one is not supposed to be possible. So if the
// requested range contains even one finalized row (in either table),
// MarkOrphaned refuses the *entire* operation and touches nothing: a
// reorg claiming to reach a finalized block is a serious anomaly (a bad
// caller, a confidence-promotion bug, or a chain doing something Base
// isn't supposed to allow), and silently skipping just that row while
// reporting success for the rest would hide it. A loud error is the
// safer contract — it forces whoever's driving the reorg to notice and
// investigate rather than proceeding as if nothing were wrong.
//
// That upfront check runs in the same transaction as the UPDATE/DELETE
// below, but under READ COMMITTED (the isolation level WithTx opens
// transactions with — see store.go) a concurrent transaction that
// promotes a row to 'finalized' *after* the check but *before* the
// UPDATE commits is still visible to the UPDATE's own snapshot. So the
// check alone is not enough to guarantee the invariant against a
// concurrent promoter; it only guarantees a loud, early refusal for the
// common case. `AND confidence <> 'finalized'` stays on both DML
// statements as the actual, structural guarantee: even under that race,
// a row that became finalized between the check and the write is
// excluded from the UPDATE/DELETE themselves, so it is never flipped to
// 'orphaned'.
//
// Being skipped is still not the same as being handled, though: a
// smaller-than-expected affected count returned alongside a nil error is
// silent partial success, which is exactly what the loud refusal above
// exists to prevent. So the count is taken a second time after the writes,
// and any change aborts the whole operation.
func (s *Store) MarkOrphaned(ctx context.Context, tx *sql.Tx, fromBlock, toBlock uint64) (int, error) {
	if fromBlock > toBlock {
		return 0, fmt.Errorf("store: mark orphaned: fromBlock %d is after toBlock %d", fromBlock, toBlock)
	}

	finalizedCount, err := countFinalized(ctx, tx, fromBlock, toBlock)
	if err != nil {
		return 0, fmt.Errorf("store: mark orphaned: check finalized rows: %w", err)
	}
	if finalizedCount > 0 {
		return 0, fmt.Errorf(
			"store: mark orphaned: refusing to orphan range %d-%d: %d row(s) already finalized — a reorg should never reach a finalized block",
			fromBlock, toBlock, finalizedCount,
		)
	}

	res, err := tx.ExecContext(ctx, `
		UPDATE swap_events
		SET status = 'orphaned'
		WHERE block_number BETWEEN $1 AND $2
		  AND status = 'canonical'
		  AND confidence <> 'finalized'
	`, fromBlock, toBlock)
	if err != nil {
		return 0, fmt.Errorf("store: mark orphaned: update swap_events: %w", err)
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("store: mark orphaned: rows affected: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `
		DELETE FROM blocks
		WHERE block_number BETWEEN $1 AND $2
		  AND confidence <> 'finalized'
	`, fromBlock, toBlock); err != nil {
		// Never return a non-zero count alongside an error: a caller
		// that only checks err would otherwise be handed a misleading
		// "rows affected" number for an operation that didn't fully
		// succeed. (The transaction this runs in should be rolled back
		// by the caller on any error, but the return value contract
		// stays honest either way.)
		return 0, fmt.Errorf("store: mark orphaned: delete blocks: %w", err)
	}

	// Re-check after the writes. The predicates above guarantee a
	// concurrently-finalized row is never flipped to 'orphaned' — but that
	// means such a row is silently *skipped*, and returning nil with a
	// quietly reduced count is the same "partial success" the loud refusal
	// at the top exists to prevent: a caller would record a rollback in
	// commit_log and carry on, while one height in the supposedly-orphaned
	// range still has canonical rows. If anything in range finalized while
	// we were working, say so and let the caller roll the transaction back.
	finalizedAfter, err := countFinalized(ctx, tx, fromBlock, toBlock)
	if err != nil {
		return 0, fmt.Errorf("store: mark orphaned: re-check finalized rows: %w", err)
	}
	if finalizedAfter != finalizedCount {
		return 0, fmt.Errorf(
			"store: mark orphaned: aborting range %d-%d: %d row(s) became finalized while orphaning (was %d) — those rows were skipped, so this operation is only partially applied",
			fromBlock, toBlock, finalizedAfter, finalizedCount,
		)
	}

	return int(rows), nil
}

// countFinalized reports how many rows in [fromBlock, toBlock] across
// swap_events and blocks are already finalized. MarkOrphaned runs it both
// before and after its writes, so it lives here rather than being written
// out twice and drifting apart.
func countFinalized(ctx context.Context, tx *sql.Tx, fromBlock, toBlock uint64) (int, error) {
	var n int
	err := tx.QueryRowContext(ctx, `
		SELECT
			(SELECT count(*) FROM swap_events WHERE block_number BETWEEN $1 AND $2 AND confidence = 'finalized')
			+
			(SELECT count(*) FROM blocks WHERE block_number BETWEEN $1 AND $2 AND confidence = 'finalized')
	`, fromBlock, toBlock).Scan(&n)
	return n, err
}

// LastKnownBlock returns the highest block number and hash this store has
// recorded, or (0, "", nil) if the blocks table is empty — an empty
// history is a legitimate starting state (e.g. before the first block has
// ever been ingested), not an error.
//
// This reads from the blocks table rather than swap_events on purpose: a
// block with zero Uniswap V3 swaps still gets an AppendBlock row but
// never a swap_events row, so deriving "the last block we know about"
// from swap_events would silently skip swap-less blocks and report a
// height that's too low.
func (s *Store) LastKnownBlock(ctx context.Context, tx *sql.Tx) (uint64, string, error) {
	var n uint64
	var h string
	err := tx.QueryRowContext(ctx, `
		SELECT block_number, block_hash FROM blocks
		ORDER BY block_number DESC
		LIMIT 1
	`).Scan(&n, &h)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, "", nil
	}
	if err != nil {
		return 0, "", fmt.Errorf("store: last known block: %w", err)
	}
	return n, h, nil
}
