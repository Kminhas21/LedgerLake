package store

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// openTestStore opens a Store against TEST_DATABASE_URL, skipping the
// calling test cleanly if that env var isn't set (per project convention
// — live-DB tests never fail just because no DB is configured), and
// truncates the tables this file's tests touch so each test starts clean.
func openTestStore(t *testing.T) *Store {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping live DB test")
	}
	s, err := Open(context.Background(), dsn)
	require.NoError(t, err)
	t.Cleanup(func() { s.Close() })

	_, err = s.DB.ExecContext(context.Background(), "TRUNCATE swap_events, commit_log, blocks RESTART IDENTITY")
	require.NoError(t, err)
	return s
}

// seedChain writes blocks [from, to] and one swap event per block,
// forming a linkable chain (each newTestBlock(n)'s parent hash is
// newTestBlock(n-1)'s hash).
func seedChain(t *testing.T, s *Store, from, to uint64) {
	t.Helper()
	require.NoError(t, s.WithTx(context.Background(), func(tx *sql.Tx) error {
		for n := from; n <= to; n++ {
			if err := AppendBlock(context.Background(), tx, newTestBlock(n)); err != nil {
				return err
			}
			if err := AppendSwapEvent(context.Background(), tx, newTestSwapEvent(n, 0)); err != nil {
				return err
			}
		}
		return nil
	}))
}

// TestMarkOrphaned_MarksCanonicalRowsInRange proves the basic contract:
// swap_events rows in [fromBlock, toBlock] flip to 'orphaned', and the
// count returned matches how many rows changed.
func TestMarkOrphaned_MarksCanonicalRowsInRange(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 100, 104) // 100, 101, 102, 103, 104

	var orphaned int
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		n, err := s.MarkOrphaned(ctx, tx, 102, 104)
		orphaned = n
		return err
	}))
	assert.Equal(t, 3, orphaned) // 102, 103, 104

	var status string
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT status FROM swap_events WHERE block_number = 103").Scan(&status))
	assert.Equal(t, "orphaned", status)
}

// TestMarkOrphaned_DoesNotTouchRowsOutsideRange proves rows below
// fromBlock and above toBlock are left canonical.
func TestMarkOrphaned_DoesNotTouchRowsOutsideRange(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 100, 104)

	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		_, err := s.MarkOrphaned(ctx, tx, 102, 103)
		return err
	}))

	for _, n := range []uint64{100, 101, 104} {
		var status string
		require.NoError(t, s.DB.QueryRowContext(ctx,
			"SELECT status FROM swap_events WHERE block_number = $1", n).Scan(&status))
		assert.Equalf(t, "canonical", status, "block %d is outside the orphaned range and must stay canonical", n)
	}
}

// TestMarkOrphaned_RefusesRangeContainingFinalizedSwapEventRow proves that
// when the requested range contains even one finalized swap_events row,
// MarkOrphaned refuses the whole operation with a loud error rather than
// silently skipping that row and reporting a smaller "success" — a reorg
// reaching a finalized block is a catastrophic anomaly, not something to
// paper over. Nothing in the range should be touched: not the finalized
// row, and not the other, non-finalized rows either.
func TestMarkOrphaned_RefusesRangeContainingFinalizedSwapEventRow(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 100, 102)

	_, err := s.DB.ExecContext(ctx,
		"UPDATE swap_events SET confidence = 'finalized' WHERE block_number = 101")
	require.NoError(t, err)

	err = s.WithTx(ctx, func(tx *sql.Tx) error {
		_, err := s.MarkOrphaned(ctx, tx, 100, 102)
		return err
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "finalized")

	for _, n := range []uint64{100, 101, 102} {
		var status string
		require.NoError(t, s.DB.QueryRowContext(ctx,
			"SELECT status FROM swap_events WHERE block_number = $1", n).Scan(&status))
		assert.Equalf(t, "canonical", status, "block %d must be untouched when the whole operation is refused", n)
	}
}

// TestMarkOrphaned_UpdatePredicateExcludesFinalizedRowPromotedMidTransaction
// proves the structural half of the finalized-row guarantee holds even
// when the upfront guard can't see it coming: a row that gets promoted
// to 'finalized' by a *different, already-committed* transaction after
// the guard's SELECT has already run, but before the UPDATE executes,
// must still be excluded by the UPDATE's own WHERE clause.
//
// WithTx opens transactions at Postgres's default READ COMMITTED
// isolation (see store.go), which means each individual statement in a
// transaction sees the latest committed data as of *that statement*, not
// a snapshot frozen at BeginTx. This test reproduces that ordering
// directly — begin a transaction, run the same finalized-count guard
// query MarkOrphaned runs (seeing 0), then have a second, independent
// connection promote a row to 'finalized' and commit, then run the same
// UPDATE MarkOrphaned runs — and confirms the newly-finalized row is
// excluded, not flipped to 'orphaned', even though the guard had already
// "passed" before the promotion happened.
func TestMarkOrphaned_UpdatePredicateExcludesFinalizedRowPromotedMidTransaction(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 100, 101)

	tx, err := s.DB.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()

	// Same guard query MarkOrphaned runs, on the same connection/tx.
	var finalizedCount int
	require.NoError(t, tx.QueryRowContext(ctx, `
		SELECT count(*) FROM swap_events WHERE block_number BETWEEN 100 AND 101 AND confidence = 'finalized'
	`).Scan(&finalizedCount))
	require.Equal(t, 0, finalizedCount, "guard must see no finalized rows yet")

	// A different, already-committed transaction promotes block 100 in
	// between the guard check above and the UPDATE below.
	_, err = s.DB.ExecContext(ctx, "UPDATE swap_events SET confidence = 'finalized' WHERE block_number = 100")
	require.NoError(t, err)

	// Same UPDATE predicate MarkOrphaned runs.
	res, err := tx.ExecContext(ctx, `
		UPDATE swap_events SET status = 'orphaned'
		WHERE block_number BETWEEN 100 AND 101 AND status = 'canonical' AND confidence <> 'finalized'
	`)
	require.NoError(t, err)
	rows, err := res.RowsAffected()
	require.NoError(t, err)
	require.NoError(t, tx.Commit())

	assert.EqualValues(t, 1, rows, "only block 101 should be orphaned; block 100 was promoted mid-transaction")

	var status100, status101 string
	require.NoError(t, s.DB.QueryRowContext(ctx, "SELECT status FROM swap_events WHERE block_number = 100").Scan(&status100))
	require.NoError(t, s.DB.QueryRowContext(ctx, "SELECT status FROM swap_events WHERE block_number = 101").Scan(&status101))
	assert.Equal(t, "canonical", status100, "the mid-transaction-finalized row must never be orphaned, guard notwithstanding")
	assert.Equal(t, "orphaned", status101)
}

// TestMarkOrphaned_RefusesRangeContainingFinalizedBlocksRow proves the
// same refusal fires when it's the blocks table (not swap_events) that
// has a finalized row in range, and that the blocks table is left fully
// intact — nothing deleted — when the operation is refused.
func TestMarkOrphaned_RefusesRangeContainingFinalizedBlocksRow(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 100, 103)

	_, err := s.DB.ExecContext(ctx,
		"UPDATE blocks SET confidence = 'finalized' WHERE block_number = 102")
	require.NoError(t, err)

	err = s.WithTx(ctx, func(tx *sql.Tx) error {
		_, err := s.MarkOrphaned(ctx, tx, 101, 103)
		return err
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "finalized")

	var count int
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT count(*) FROM blocks WHERE block_number BETWEEN 101 AND 103").Scan(&count))
	assert.Equal(t, 3, count, "the refused operation must not delete any blocks row, finalized or not")
}

// TestMarkOrphaned_DeletesBlocksInRangeOnly proves the blocks table
// cleanup mirrors swap_events for the ordinary (no finalized rows) case:
// rows inside the range are deleted, rows outside it are left alone.
func TestMarkOrphaned_DeletesBlocksInRangeOnly(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 100, 103)

	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		_, err := s.MarkOrphaned(ctx, tx, 101, 103)
		return err
	}))

	var count int
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT count(*) FROM blocks WHERE block_number BETWEEN 101 AND 103").Scan(&count))
	assert.Equal(t, 0, count, "blocks 101-103 are in range: their rows must be deleted")

	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT count(*) FROM blocks WHERE block_number = 100").Scan(&count))
	assert.Equal(t, 1, count, "block 100 is outside the range: its blocks row must survive")
}

// TestMarkOrphaned_ThenReingest_CanonicalQueryReturnsOnlyNewFork exercises
// the full reorg-recovery shape: orphan the old fork, then insert the new
// fork's rows at the very same heights (a different block_hash, so the
// UNIQUE(block_hash, log_index) constraint doesn't conflict), and confirm
// a status='canonical' query returns only the new fork's data.
func TestMarkOrphaned_ThenReingest_CanonicalQueryReturnsOnlyNewFork(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 100, 102) // old fork

	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		_, err := s.MarkOrphaned(ctx, tx, 101, 102)
		return err
	}))

	// Re-ingest the new fork at heights 101-102 with different hashes.
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		for n := uint64(101); n <= 102; n++ {
			newBlock := newTestBlock(n)
			newBlock.Hash += "-fork"
			newBlock.ParentHash += "-fork"
			if n == 101 {
				newBlock.ParentHash = newTestBlock(100).Hash // reconnects to the shared ancestor
			}
			if err := AppendBlock(ctx, tx, newBlock); err != nil {
				return err
			}
			newEvent := newTestSwapEvent(n, 0)
			newEvent.BlockHash += "-fork"
			if err := AppendSwapEvent(ctx, tx, newEvent); err != nil {
				return err
			}
		}
		return nil
	}))

	rows, err := s.DB.QueryContext(ctx,
		"SELECT block_number, block_hash FROM swap_events WHERE block_number IN (101, 102) AND status = 'canonical' ORDER BY block_number")
	require.NoError(t, err)
	defer rows.Close()

	var got []string
	for rows.Next() {
		var n uint64
		var hash string
		require.NoError(t, rows.Scan(&n, &hash))
		got = append(got, hash)
	}
	require.Len(t, got, 2, "only the two new-fork rows should be canonical at heights 101-102")
	for _, hash := range got {
		assert.Contains(t, hash, "-fork", "canonical rows at the reorged heights must belong to the new fork")
	}

	// The old fork's rows are still present, just orphaned — never deleted.
	var orphanedCount int
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT count(*) FROM swap_events WHERE block_number IN (101, 102) AND status = 'orphaned'").Scan(&orphanedCount))
	assert.Equal(t, 2, orphanedCount)
}

// TestMarkOrphaned_AtomicWithCommitLog proves orphaning and the
// commit_log write happen atomically: if the transaction fails after
// MarkOrphaned ran but before RecordCommit does, the whole thing rolls
// back — no rows end up orphaned with no recorded version.
func TestMarkOrphaned_AtomicWithCommitLog(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 200, 201)

	boom := errors.New("simulated failure after orphaning, before commit_log write")
	err := s.WithTx(ctx, func(tx *sql.Tx) error {
		if _, err := s.MarkOrphaned(ctx, tx, 200, 201); err != nil {
			return err
		}
		return boom // fail before RecordCommit runs
	})
	require.ErrorIs(t, err, boom)

	var status string
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT status FROM swap_events WHERE block_number = 200").Scan(&status))
	assert.Equal(t, "canonical", status, "a rolled-back transaction must leave rows exactly as they were")

	var commitCount int
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT count(*) FROM commit_log").Scan(&commitCount))
	assert.Equal(t, 0, commitCount)

	// Now do it for real, in one transaction: MarkOrphaned + RecordCommit
	// together, proving the success path records exactly one rollback
	// commit_log row alongside the orphaning.
	var affected int
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		n, err := s.MarkOrphaned(ctx, tx, 200, 201)
		if err != nil {
			return err
		}
		affected = n
		start, end := uint64(200), uint64(201)
		_, err = RecordCommit(ctx, tx, "swap_events", "rollback", &start, &end, n, nil)
		return err
	}))
	assert.Equal(t, 2, affected)

	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT count(*) FROM commit_log WHERE operation = 'rollback'").Scan(&commitCount))
	assert.Equal(t, 1, commitCount)
}

// TestLastKnownBlock_ReturnsHighestBlock proves LastKnownBlock reads the
// blocks table (not swap_events), so a block with no swaps still counts.
func TestLastKnownBlock_ReturnsHighestBlock(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		if err := AppendBlock(ctx, tx, newTestBlock(300)); err != nil {
			return err
		}
		// Block 301 has no swap event at all — LastKnownBlock must still
		// see it, which a swap_events-based query would miss.
		return AppendBlock(ctx, tx, newTestBlock(301))
	}))

	var n uint64
	var hash string
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		n, hash, err = s.LastKnownBlock(ctx, tx)
		return err
	}))
	assert.Equal(t, uint64(301), n)
	assert.Equal(t, newTestBlock(301).Hash, hash)
}

// TestLastKnownBlock_EmptyTable_ReturnsZeroNoError proves an empty blocks
// table is a legitimate starting state, not an error.
func TestLastKnownBlock_EmptyTable_ReturnsZeroNoError(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	var n uint64
	var hash string
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		n, hash, err = s.LastKnownBlock(ctx, tx)
		return err
	}))
	assert.Equal(t, uint64(0), n)
	assert.Equal(t, "", hash)
}
