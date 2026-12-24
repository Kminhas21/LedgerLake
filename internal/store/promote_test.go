package store

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// confidenceOf reads a single row's confidence column directly, bypassing
// every guard PromoteConfidence itself carries, so a test can assert on
// ground truth rather than on another query built the same way the code
// under test is.
func confidenceOf(t *testing.T, s *Store, table string, n uint64) string {
	t.Helper()
	var c string
	// table is always a literal passed by this file's own tests, never
	// caller input, so interpolating it here is not the injection hole
	// internal/query's safeCol machinery exists to close elsewhere.
	err := s.DB.QueryRowContext(context.Background(),
		"SELECT confidence FROM "+table+" WHERE block_number = $1", n).Scan(&c)
	require.NoError(t, err)
	return c
}

// anchorAt is the block seedChain stores at height n.
func anchorAt(n uint64) Anchor { return Anchor{Number: n, Hash: newTestBlock(n).Hash} }

// TestPromoteConfidence_TierBoundaryIsExact is the core off-by-one check
// this task's spec calls out as the whole risk: a block exactly AT the
// finalized head must be finalized (not merely safe), a block exactly AT
// the safe head must be safe (not finalized, not unsafe), and a block one
// above the safe head must stay unsafe.
func TestPromoteConfidence_TierBoundaryIsExact(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 8, 12)

	var result PromotionResult
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		result, err = PromoteConfidence(ctx, tx, anchorAt(11), anchorAt(10)) // safe=11, finalized=10
		return err
	}))

	// At/under the finalized head: finalized.
	for _, n := range []uint64{8, 9, 10} {
		assert.Equal(t, "finalized", confidenceOf(t, s, "blocks", n), "blocks height %d", n)
		assert.Equal(t, "finalized", confidenceOf(t, s, "swap_events", n), "swap_events height %d", n)
	}
	// Exactly one above the finalized head, at the safe head: safe, not finalized.
	assert.Equal(t, "safe", confidenceOf(t, s, "blocks", 11))
	assert.Equal(t, "safe", confidenceOf(t, s, "swap_events", 11))
	// One above the safe head: still unsafe.
	assert.Equal(t, "unsafe", confidenceOf(t, s, "blocks", 12))
	assert.Equal(t, "unsafe", confidenceOf(t, s, "swap_events", 12))

	// Counts: 8,9,10 promoted straight to finalized; only 11 promoted to
	// safe (8-10 are excluded from the safe UPDATE because they are
	// already finalized by the time it runs).
	assert.EqualValues(t, 3, result.BlocksPromotedToFinalized)
	assert.EqualValues(t, 1, result.BlocksPromotedToSafe)
	assert.EqualValues(t, 3, result.SwapEventsPromotedToFinalized)
	assert.EqualValues(t, 1, result.SwapEventsPromotedToSafe)
}

// TestPromoteConfidence_NeverDemotesAFinalizedRow is the mutation-killing
// version of the monotonic rule. It is deliberately constructed so that a
// broken guard — the safe-tier UPDATE missing its 'finalized' exclusion —
// WOULD flip the row, rather than the row simply being out of either
// statement's height range: after the first pass promotes height 3 to
// finalized, the height predicate for the safe UPDATE in the very same
// pass genuinely includes height 3 (3 <= safeHeight 5). Only the
// `confidence NOT IN ('safe', 'finalized')` predicate (or, equivalently,
// `<> 'finalized'`) keeps it from being overwritten back down to 'safe'
// immediately afterwards, in the same transaction.
func TestPromoteConfidence_NeverDemotesAFinalizedRow(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 1, 8)

	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		_, err := PromoteConfidence(ctx, tx, anchorAt(5), anchorAt(3)) // safe=5, finalized=3
		return err
	}))
	require.Equal(t, "finalized", confidenceOf(t, s, "blocks", 3),
		"height 3 must be finalized after the first pass")
	require.Equal(t, "finalized", confidenceOf(t, s, "swap_events", 3),
		"height 3 must be finalized after the first pass")

	// Second pass: the node's finalized tag briefly reports LOWER than
	// what is already finalized (a stale/lagging RPC answer), while its
	// safe tag has advanced past height 3. If promotion ever let a lower
	// later watermark pull a row back down, this is where it would show:
	// height 3 is back in the safe UPDATE's range (3 <= 8) with a
	// finalizedHeight (2) that no longer covers it.
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		_, err := PromoteConfidence(ctx, tx, anchorAt(8), anchorAt(2)) // safe=8, finalized=2 (regressed)
		return err
	}))

	assert.Equal(t, "finalized", confidenceOf(t, s, "blocks", 3),
		"a later pass with a lower finalized watermark must not demote an already-finalized row")
	assert.Equal(t, "finalized", confidenceOf(t, s, "swap_events", 3),
		"a later pass with a lower finalized watermark must not demote an already-finalized row")
}

// TestPromoteConfidence_OrphanedRowsNeverPromoted proves the
// status='canonical' guard on swap_events: a row that lost its fork must
// never be promoted, at any tier, no matter how far the watermarks move
// past its height. It uses the real MarkOrphaned path (not a hand-written
// UPDATE) so the fixture matches what production actually does to an
// orphaned row's blocks/swap_events pair.
func TestPromoteConfidence_OrphanedRowsNeverPromoted(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 1, 3)

	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		_, err := s.MarkOrphaned(ctx, tx, 2, 2)
		return err
	}))

	// MarkOrphaned deletes the blocks row for an orphaned height outright
	// (see its own doc comment), so there is nothing left in blocks to
	// wrongly promote at height 2 — confirm that directly.
	var blocksCount int
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT count(*) FROM blocks WHERE block_number = 2").Scan(&blocksCount))
	require.Equal(t, 0, blocksCount, "MarkOrphaned must have removed the blocks row at height 2")

	// The height is refilled by the block that won, so the finalized anchor
	// covers it and its links are intact — the strongest possible promotion
	// for the orphaned row's height, to prove "at any tier" rather than
	// merely "not yet".
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		if err := AppendBlock(ctx, tx, newTestBlock(2)); err != nil {
			return err
		}
		_, err := PromoteConfidence(ctx, tx, anchorAt(3), anchorAt(3))
		return err
	}))

	assert.Equal(t, "unsafe", confidenceOf(t, s, "swap_events", 2),
		"an orphaned row must never be promoted, at any tier")
	// Sanity check that the range genuinely reached the surviving
	// heights, so this isn't passing because nothing in range was
	// promoted at all.
	assert.Equal(t, "finalized", confidenceOf(t, s, "swap_events", 1))
	assert.Equal(t, "finalized", confidenceOf(t, s, "swap_events", 3))
}

// TestPromoteConfidence_BlocksAndSwapEventsAgree proves the two tables
// never disagree about a height's confidence after a promotion pass —
// they are promoted from the same two watermarks inside one transaction.
func TestPromoteConfidence_BlocksAndSwapEventsAgree(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 1, 6)

	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		_, err := PromoteConfidence(ctx, tx, anchorAt(4), anchorAt(2))
		return err
	}))

	for n := uint64(1); n <= 6; n++ {
		assert.Equal(t, confidenceOf(t, s, "blocks", n), confidenceOf(t, s, "swap_events", n),
			"blocks and swap_events must agree on height %d's confidence", n)
	}
}

// TestPromoteConfidence_LocksTablesInMarkOrphanedsOrder overlaps the two: the
// reorg already holds the swap row at height 3 when promotion reaches it, then
// goes on to delete the blocks row. Promotion holding that blocks row by then
// would deadlock, and a reorg that fails to persist halts the pipeline.
func TestPromoteConfidence_LocksTablesInMarkOrphanedsOrder(t *testing.T) {
	s := openTestStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	seedChain(t, s, 1, 3)

	promoted := make(chan error, 1)
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "SELECT 1 FROM swap_events WHERE block_number = 3 FOR UPDATE"); err != nil {
			return err
		}
		go func() {
			promoted <- s.WithTx(ctx, func(tx *sql.Tx) error {
				_, err := PromoteConfidence(ctx, tx, anchorAt(3), anchorAt(3))
				return err
			})
		}()
		require.Eventually(t, func() bool {
			var waiting bool
			err := s.DB.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&waiting)
			return err == nil && waiting
		}, 10*time.Second, 10*time.Millisecond, "promotion never reached the locked row")
		_, err := s.MarkOrphaned(ctx, tx, 3, 3)
		return err
	}), "the reorg must win")

	// The block promotion was anchored on is gone, so the pass must leave
	// nothing behind: the swap rows below it were already written by then.
	require.ErrorIs(t, <-promoted, ErrAnchorMoved)
	for n := uint64(1); n <= 3; n++ {
		assert.Equal(t, "unsafe", confidenceOf(t, s, "swap_events", n), "height %d", n)
	}
	assert.Equal(t, "unsafe", confidenceOf(t, s, "blocks", 2))
}

// Only the tier whose anchor is stored may promote.
func TestPromoteConfidence_ForeignAnchorPromotesNothing(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 1, 4)

	var result PromotionResult
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		result, err = PromoteConfidence(ctx, tx, Anchor{Number: 4, Hash: "0xother"}, anchorAt(2))
		return err
	}))

	assert.False(t, result.SafeAnchored)
	assert.True(t, result.FinalizedAnchored)
	for n, want := range map[uint64]string{1: "finalized", 2: "finalized", 3: "unsafe", 4: "unsafe"} {
		assert.Equal(t, want, confidenceOf(t, s, "blocks", n), "height %d", n)
		assert.Equal(t, want, confidenceOf(t, s, "swap_events", n), "height %d", n)
	}
}

// A matching anchor vouches for its own ancestors only: a row below it that the
// parent hashes do not reach belongs to some other fork.
func TestPromoteConfidence_StopsWhereParentHashesStopLinking(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 1, 5)
	_, err := s.DB.ExecContext(ctx, "UPDATE blocks SET block_hash = '0xother' WHERE block_number = 3")
	require.NoError(t, err)

	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		_, err := PromoteConfidence(ctx, tx, anchorAt(5), anchorAt(5))
		return err
	}))

	for n, want := range map[uint64]string{3: "unsafe", 4: "finalized", 5: "finalized"} {
		assert.Equal(t, want, confidenceOf(t, s, "blocks", n), "height %d", n)
		assert.Equal(t, want, confidenceOf(t, s, "swap_events", n), "height %d", n)
	}
}

// PromotionTop answers like ResumePoint while looking only at history from the
// highest finalized block up.
func TestPromotionTop(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	for _, tc := range []struct {
		name        string
		stored      []uint64
		finalizedTo uint64
		want        uint64
	}{
		{"empty store", nil, 0, 0},
		{"nothing finalized", []uint64{3, 4, 5}, 0, 5},
		{"everything finalized", []uint64{1, 2, 3}, 3, 3},
		{"no hole", []uint64{1, 2, 3, 4, 5}, 2, 5},
		{"hole inside the unfinalized tail", []uint64{1, 2, 3, 4, 6, 7}, 2, 4},
		{"hole directly above the finalized blocks", []uint64{1, 2, 4, 5}, 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := s.DB.ExecContext(ctx, "TRUNCATE blocks")
			require.NoError(t, err)
			var top uint64
			require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
				for _, n := range tc.stored {
					if err := AppendBlock(ctx, tx, newTestBlock(n)); err != nil {
						return err
					}
				}
				if _, err := tx.ExecContext(ctx, "UPDATE blocks SET confidence = 'finalized' WHERE block_number <= $1", tc.finalizedTo); err != nil {
					return err
				}
				var err error
				top, err = PromotionTop(ctx, tx)
				return err
			}))
			assert.Equal(t, tc.want, top)
		})
	}
}

// The anchor vouches for blocks rows, so a swap row counts as proven only when
// it belongs to the block stored at its height.
func TestPromoteConfidence_SwapRowOfAnotherBlockIsNotPromoted(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 1, 3)
	stray := newTestSwapEvent(2, 1)
	stray.BlockHash = "0xother"
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		if _, _, err := AppendSwapEvent(ctx, tx, stray); err != nil {
			return err
		}
		_, err := PromoteConfidence(ctx, tx, anchorAt(3), anchorAt(2))
		return err
	}))

	var got string
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT string_agg(block_hash || '=' || confidence, ' ' ORDER BY block_number, log_index) FROM swap_events").Scan(&got))
	assert.Equal(t, "0xblock1=finalized 0xblock2=finalized 0xother=unsafe 0xblock3=safe", got)
}
