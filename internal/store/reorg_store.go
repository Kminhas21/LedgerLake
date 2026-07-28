package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// ErrFinalizedInRange is returned by MarkOrphaned when the range it was
// asked to orphan contains a finalized row, in either table. It is a
// sentinel rather than a message because the two callers must react
// differently and errors.Is is the only way to tell them apart without
// matching on text: a live reorg reaching finalized data is already fatal
// through the reorg path, whereas recovery hitting it means the range it
// must clear cannot be cleared at all, and no retry or restart will change
// that.
var ErrFinalizedInRange = errors.New("store: range contains finalized rows")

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
			"store: mark orphaned: refusing to orphan range %d-%d: %d row(s) already finalized — a reorg should never reach a finalized block: %w",
			fromBlock, toBlock, finalizedCount, ErrFinalizedInRange,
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
			"store: mark orphaned: aborting range %d-%d: %d row(s) became finalized while orphaning (was %d) — those rows were skipped, so this operation is only partially applied: %w",
			fromBlock, toBlock, finalizedAfter, finalizedCount, ErrFinalizedInRange,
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

// ResumePoint returns the highest block below which recorded history has
// no holes — the end of the contiguous run of blocks rows starting at the
// lowest height on record — together with that block's hash. An empty
// blocks table returns (0, "", nil).
//
// This, not LastKnownBlock, is where an indexer must restart, and the
// difference is the whole crash-recovery story. A reorg rollback deletes
// the abandoned fork's blocks rows in [CommonAncestor+1, OldTip] and
// writes the new fork's block in the same transaction, so a crash right
// afterwards leaves history looking like 1,2,3,_,5': MAX(block_number) is
// 5, but heights 4 onwards are exactly what still needs ingesting.
// Resuming from the maximum would step straight over that hole and never
// fetch block 4 again — a permanent gap in the versioned dataset that
// nothing downstream could detect.
//
// Deriving the answer from the table itself, rather than from any
// in-memory marker, is what makes it survive a crash: whatever killed the
// process, the first missing height is still the first missing height.
// It is also self-healing for holes from any other cause — an interrupted
// backfill, a failed write — not just for reorgs.
//
// The query asks for the lowest recorded height that has no successor.
// With no holes that is simply the maximum; with a hole it is the block
// just below the first one.
//
// What this function does *not* do is make its own answer true. It reports
// where the un-ingested range begins; something has to actually clear that
// range, or rows left above the hole survive re-ingestion (AppendBlock's
// ON CONFLICT (block_number) DO NOTHING preserves whatever is already
// there). That is the caller's job — see chain.Pipeline.Resume, which
// discards everything above this height in the same transaction.
func (s *Store) ResumePoint(ctx context.Context, tx *sql.Tx) (uint64, string, error) {
	var n uint64
	var h string
	err := tx.QueryRowContext(ctx, `
		SELECT b.block_number, b.block_hash
		FROM blocks b
		WHERE NOT EXISTS (
			SELECT 1 FROM blocks nxt WHERE nxt.block_number = b.block_number + 1
		)
		ORDER BY b.block_number
		LIMIT 1
	`).Scan(&n, &h)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, "", nil
	}
	if err != nil {
		return 0, "", fmt.Errorf("store: resume point: %w", err)
	}
	return n, h, nil
}

// RecentBlocks returns the run of up to limit blocks ending at upTo that
// provably links — each row's parent_hash is the hash of the row one
// height below it — oldest first. It stops at the first height that is
// missing or does not link, and returns nothing at all when no block is
// recorded at upTo itself.
//
// It exists to rebuild a ReorgDetector's in-memory ring after a restart.
// Seeding that ring with a single block is not enough: the ancestor walk
// descends the old chain through each entry's parent_hash, so with one
// entry it can compare exactly one height and then has nothing to read
// one step down. A reorg two blocks deep — ordinary on any chain — would
// fail with "nothing recorded at height N" and halt the indexer, on the
// same head, every restart. The blocks table already stores parent_hash,
// so handing back a window of real history costs one query and makes the
// walk work to its full lookback depth immediately.
//
// The linking is enforced by the recursive walk below rather than assumed
// from the caller's choice of upTo. An earlier version selected
// `block_number <= upTo ORDER BY block_number DESC LIMIT n`, which
// guarantees neither contiguity nor linkage: it happened to be correct
// only because Resume always passes ResumePoint. Seeding the detector's
// ring is exactly the wrong place to trust a happens-to-hold property —
// the ring is what every later reorg is judged against, so a single
// non-linking pair recorded in blocks would be replayed into memory as if
// it were real chain history.
func (s *Store) RecentBlocks(ctx context.Context, tx *sql.Tx, upTo uint64, limit int) ([]Block, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := tx.QueryContext(ctx, `
		WITH RECURSIVE walk AS (
			SELECT block_number, block_hash, parent_hash, timestamp, 1 AS depth
			FROM blocks
			WHERE block_number = $1
		  UNION ALL
			SELECT b.block_number, b.block_hash, b.parent_hash, b.timestamp, walk.depth + 1
			FROM blocks b
			JOIN walk ON b.block_number = walk.block_number - 1
			         AND b.block_hash = walk.parent_hash
			WHERE walk.depth < $2
		)
		SELECT block_number, block_hash, parent_hash, timestamp
		FROM walk
		ORDER BY block_number
	`, upTo, limit)
	if err != nil {
		return nil, fmt.Errorf("store: recent blocks: %w", err)
	}
	defer rows.Close()

	var out []Block
	for rows.Next() {
		var b Block
		if err := rows.Scan(&b.Number, &b.Hash, &b.ParentHash, &b.Timestamp); err != nil {
			return nil, fmt.Errorf("store: recent blocks: scan: %w", err)
		}
		out = append(out, b)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: recent blocks: %w", err)
	}
	return out, nil
}

// HighestLiveHeight returns the highest height at which recorded history
// still asserts something current, and whether any such height exists.
//
// "Live" means a row that still makes a claim about the chain as it stands:
// a blocks row (this height is ingested) or a swap_events row that has not
// been orphaned (this trade is canonical). An orphaned swap row is settled
// history — it records what the index used to believe and asserts nothing
// about now — so it is deliberately not counted.
//
// Both tables matter, and so does that exclusion. A committed reorg
// rollback deletes the abandoned fork's blocks rows but only *relabels* its
// swap rows, so a height above the resume point can hold swap rows with no
// blocks row: asking blocks alone would under-report the range recovery
// still has to clear. Counting orphaned rows, on the other hand,
// over-reports it forever — once a discard has run, those relabelled rows
// are all that remains above the resume point, so a recovery that keyed off
// "is anything recorded up there" would find them on every subsequent
// restart and roll the same range back again and again. commit_log rows are
// permanent, so each of those would be an unrepairable phantom version.
//
// Excluding them makes the answer a question about outstanding work rather
// than about row existence, which is what makes the discard idempotent: the
// second call after a discard finds nothing left to do, because there is
// nothing left that claims to be current.
func (s *Store) HighestLiveHeight(ctx context.Context, tx *sql.Tx) (uint64, bool, error) {
	var n sql.NullInt64
	err := tx.QueryRowContext(ctx, `
		SELECT max(block_number) FROM (
			SELECT block_number FROM blocks
			UNION ALL
			SELECT block_number FROM swap_events WHERE status <> 'orphaned'
		) AS live
	`).Scan(&n)
	if err != nil {
		return 0, false, fmt.Errorf("store: highest live height: %w", err)
	}
	if !n.Valid {
		return 0, false, nil
	}
	return uint64(n.Int64), true, nil
}

// LastKnownBlock returns the highest block number and hash this store has
// recorded, or (0, "", nil) if the blocks table is empty — an empty
// history is a legitimate starting state (e.g. before the first block has
// ever been ingested), not an error.
//
// This reads from the blocks table rather than swap_events on purpose: a
// block with zero Uniswap V3 swaps still gets an AppendBlock row but never
// a swap_events row, so deriving "the last block we know about" from
// swap_events would silently skip swap-less blocks and report a height
// that's too low.
//
// It is *not* where an indexer restarts — that is ResumePoint, and after a
// reorg rollback the two deliberately differ.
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
