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
// Both statements exclude confidence='finalized' rows. Base blocks reach
// 'finalized' confidence only once they are deep enough behind the chain
// tip that Base's own consensus guarantees them immutable — reorging one
// is not supposed to be possible. Filtering on confidence here is a
// defensive floor, not just a documentation promise: even if a caller
// passes a range that (incorrectly) includes a finalized height, this
// function still refuses to touch it.
func (s *Store) MarkOrphaned(ctx context.Context, tx *sql.Tx, fromBlock, toBlock uint64) (int, error) {
	if fromBlock > toBlock {
		return 0, fmt.Errorf("store: mark orphaned: fromBlock %d is after toBlock %d", fromBlock, toBlock)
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
		return int(rows), fmt.Errorf("store: mark orphaned: delete blocks: %w", err)
	}

	return int(rows), nil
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
