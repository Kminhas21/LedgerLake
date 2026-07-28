package store

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"miniedge/blockchain/internal/testdb"
)

// openTestStore opens a Store against TEST_DATABASE_URL, skipping the
// calling test cleanly if that env var isn't set (per project convention
// — live-DB tests never fail just because no DB is configured), and
// truncates the tables this package's tests touch so each test starts
// clean.
//
// It is the only place in this package that opens the database, which is
// what makes the shared-database lock unavoidable: `go test ./...` runs
// this package and internal/chain in parallel against one database, and
// the truncate below would otherwise delete rows out from under whichever
// test the other package happens to be running. See internal/testdb.
func openTestStore(t *testing.T) *Store {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping live DB test")
	}
	s, err := Open(context.Background(), dsn)
	require.NoError(t, err)
	t.Cleanup(func() { s.Close() })

	release, err := testdb.Acquire(context.Background(), s.DB)
	require.NoError(t, err)
	t.Cleanup(release)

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
			if _, _, err := AppendSwapEvent(context.Background(), tx, newTestSwapEvent(n, 0)); err != nil {
				return err
			}
		}
		return nil
	}))
}

// TestResumePoint_StopsBelowTheFirstHole is the core crash-recovery
// query. A committed reorg rollback deletes the abandoned fork's rows and
// writes the new tip in the same transaction, so history reads 1,2,3,_,5'.
// MAX(block_number) is 5 and resuming there steps over height 4 forever;
// the end of the contiguous run is 3, which is exactly where the new fork
// still needs ingesting from.
func TestResumePoint_StopsBelowTheFirstHole(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		for _, n := range []uint64{1, 2, 3, 5} {
			if err := AppendBlock(ctx, tx, newTestBlock(n)); err != nil {
				return err
			}
		}
		return nil
	}))

	var n uint64
	var h string
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		n, h, err = s.ResumePoint(ctx, tx)
		return err
	}))
	assert.Equal(t, uint64(3), n)
	assert.Equal(t, newTestBlock(3).Hash, h)

	// LastKnownBlock deliberately answers a different question, and using
	// it here is the bug this function exists to prevent.
	var last uint64
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		last, _, err = s.LastKnownBlock(ctx, tx)
		return err
	}))
	assert.Equal(t, uint64(5), last, "the maximum height is not the resume point when history has a hole")
}

// TestResumePoint_ContiguousAndEmpty covers the two ordinary cases: no
// holes at all (resume at the tip), and a first-ever start (nothing to
// resume from, which is a normal state rather than an error).
func TestResumePoint_ContiguousAndEmpty(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	var n uint64
	var h string
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		n, h, err = s.ResumePoint(ctx, tx)
		return err
	}))
	assert.Zero(t, n)
	assert.Empty(t, h)

	seedChain(t, s, 10, 14)
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		n, h, err = s.ResumePoint(ctx, tx)
		return err
	}))
	assert.Equal(t, uint64(14), n)
	assert.Equal(t, newTestBlock(14).Hash, h)
}

// TestRecentBlocks_ReturnsAWalkableWindow proves the reseeding query hands
// back what a reorg ancestor walk actually needs: a bounded window of
// consecutive blocks, oldest first, each carrying the parent_hash the walk
// descends through. A single row is not enough — the walk could compare
// one height and then have nothing to read below it.
func TestRecentBlocks_ReturnsAWalkableWindow(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 1, 10)

	var got []Block
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		got, err = s.RecentBlocks(ctx, tx, 8, 4)
		return err
	}))

	require.Len(t, got, 4, "limit caps the window")
	assert.Equal(t, uint64(5), got[0].Number, "oldest first")
	assert.Equal(t, uint64(8), got[3].Number, "nothing above upTo")
	for i := 1; i < len(got); i++ {
		assert.Equal(t, got[i-1].Hash, got[i].ParentHash,
			"each entry must link to the one below it, or the walk cannot descend")
	}

	// A window larger than recorded history is not an error.
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		got, err = s.RecentBlocks(ctx, tx, 3, 64)
		return err
	}))
	assert.Len(t, got, 3)
}

// TestRecentBlocks_StopsAtTheFirstPairThatDoesNotLink is what makes the
// test above honest. Its assertion — that the returned window links — was
// previously guaranteed by nothing: the query said
// `block_number <= upTo ORDER BY block_number DESC LIMIT n`, which returns
// whatever rows exist at those heights whether or not they chain. It
// passed only because the caller happened to pass a height below which
// history was known to be clean.
//
// A window is seeded straight into the ReorgDetector's ring, and the ring
// is what every later reorg is judged against, so a non-linking pair
// replayed into it would be treated as real chain history. The query now
// walks parent_hash and stops where the chain stops, which is a property
// rather than a coincidence.
func TestRecentBlocks_StopsAtTheFirstPairThatDoesNotLink(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 1, 6)

	// Height 4 now holds a block belonging to some other fork: the row is
	// present, so there is no gap in block_number, but 5's parent_hash no
	// longer names it.
	_, err := s.DB.ExecContext(ctx,
		"UPDATE blocks SET block_hash = '0xother4', parent_hash = '0xother3' WHERE block_number = 4")
	require.NoError(t, err)

	var got []Block
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		got, err = s.RecentBlocks(ctx, tx, 6, 64)
		return err
	}))

	require.Len(t, got, 2, "the walk must stop below the break, not stride over it")
	assert.Equal(t, uint64(5), got[0].Number)
	assert.Equal(t, uint64(6), got[1].Number)

	// Nothing recorded at upTo means nothing to walk from.
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		got, err = s.RecentBlocks(ctx, tx, 99, 64)
		return err
	}))
	assert.Empty(t, got)
}

// TestHighestLiveHeight_CountsOutstandingWorkNotRowExistence pins both
// halves of the question recovery actually asks: not "is anything recorded
// above the resume point" but "is anything up there still claiming to be
// current".
//
// Both tables have to be consulted, because a committed rollback deletes
// the abandoned fork's blocks rows while only relabelling its swap rows —
// so a height can carry a canonical swap row with no blocks row above it,
// and blocks alone would under-report the range recovery must clear.
//
// And orphaned rows have to be excluded, because they are the residue the
// clearing itself leaves behind. Counting them would make the answer
// permanently "yes, there is work above the resume point", so every restart
// would roll the same range back again and append another permanent
// commit_log row for a rollback that did not happen.
func TestHighestLiveHeight_CountsOutstandingWorkNotRowExistence(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	var top uint64
	var any bool
	read := func() {
		require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
			var err error
			top, any, err = s.HighestLiveHeight(ctx, tx)
			return err
		}))
	}

	read()
	assert.False(t, any, "an empty store has nothing outstanding")
	assert.Zero(t, top)

	seedChain(t, s, 1, 5)

	// A canonical swap row at a height whose blocks row is missing: real
	// outstanding work that a blocks-only query cannot see.
	_, err := s.DB.ExecContext(ctx, "DELETE FROM blocks WHERE block_number = 5")
	require.NoError(t, err)

	read()
	require.True(t, any)
	assert.Equal(t, uint64(5), top, "a canonical swap row still asserts something at height 5")

	var maxBlockRow uint64
	require.NoError(t, s.DB.QueryRowContext(ctx, "SELECT max(block_number) FROM blocks").Scan(&maxBlockRow))
	assert.Equal(t, uint64(4), maxBlockRow, "blocks alone would have answered 4")

	// Now clear 4-5 the way recovery does. Afterwards the swap rows are
	// still there, orphaned — and must no longer count as outstanding.
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		_, err := s.MarkOrphaned(ctx, tx, 4, 5)
		return err
	}))

	var orphanedRows int
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT count(*) FROM swap_events WHERE block_number IN (4, 5) AND status = 'orphaned'").Scan(&orphanedRows))
	require.Equal(t, 2, orphanedRows, "the rows are still recorded; only their status changed")

	read()
	require.True(t, any)
	assert.Equal(t, uint64(3), top,
		"orphaned rows are settled history, so clearing the range leaves nothing outstanding above 3")
}

// backendPID returns the Postgres backend process id serving tx. The
// lock-ordering tests below use it to identify one specific connection.
func backendPID(t *testing.T, tx *sql.Tx) int {
	t.Helper()
	var pid int
	require.NoError(t, tx.QueryRowContext(context.Background(), "SELECT pg_backend_pid()").Scan(&pid))
	return pid
}

// waitUntilBlockedBy blocks until some backend is waiting on a lock held
// by the backend with id holderPID.
//
// The scoping to holderPID matters. pg_stat_activity is instance-wide: a
// bare "is anything blocked?" predicate is satisfied by an unrelated
// blocked connection — another database on the same server, or a
// transaction leaked by an earlier failed run of these very tests. If it
// fired early, the promoter would commit before MarkOrphaned's DML had
// taken the lock, MarkOrphaned would hit its *upfront* refusal instead of
// the race, and the test would pass green without ever exercising what it
// claims to. Asking specifically "is anyone blocked by this connection"
// cannot be satisfied by anything but the interleaving we are building.
func waitUntilBlockedBy(t *testing.T, s *Store, holderPID int) {
	t.Helper()
	require.Eventually(t, func() bool {
		var blocked int
		if err := s.DB.QueryRowContext(context.Background(),
			"SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))",
			holderPID).Scan(&blocked); err != nil {
			return false
		}
		return blocked > 0
	}, 10*time.Second, 20*time.Millisecond,
		"expected a statement to be waiting on the lock held by backend %d", holderPID)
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

// TestMarkOrphaned_FinalizedPromotionMidCall_AbortsInsteadOfPartiallyApplying
// drives the *real* MarkOrphaned through the promotion race, rather than
// re-typing its guard and its UPDATE into the test body. An earlier
// version of this test did the latter, which meant it would still have
// passed with `AND confidence <> 'finalized'` deleted from reorg_store.go
// — it was asserting about a copy of the code, not the code.
//
// The race is built deterministically, no sleeps and no chance of running
// out of order, using Postgres's own row locking:
//
//  1. A promoter transaction UPDATEs block 100 to 'finalized' and does not
//     commit. That takes a row lock and leaves the change invisible to
//     everyone else (WithTx runs at READ COMMITTED — see store.go).
//  2. MarkOrphaned starts in a goroutine. Its upfront guard sees zero
//     finalized rows, because the promotion is still uncommitted, so it
//     proceeds — this is exactly the window the guard cannot cover.
//  3. Its UPDATE then blocks on the row lock. We wait for that to actually
//     be true by asking Postgres who is blocked on whom, then commit the
//     promoter.
//  4. MarkOrphaned's UPDATE wakes up, re-evaluates its WHERE against the
//     now-committed row (READ COMMITTED re-checks after a lock wait), and
//     skips block 100.
//
// Skipping is correct, but silently returning "1 row orphaned, no error"
// would leave the caller believing the range was handled while block 100
// still has canonical rows. MarkOrphaned must abort so the transaction
// rolls back and nothing is half-applied.
func TestMarkOrphaned_FinalizedPromotionMidCall_AbortsInsteadOfPartiallyApplying(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 100, 101)

	// (1) Uncommitted promotion of block 100, holding its row lock.
	promoter, err := s.DB.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer promoter.Rollback() //nolint:errcheck // no-op once committed below
	promoterPID := backendPID(t, promoter)
	_, err = promoter.ExecContext(ctx,
		"UPDATE swap_events SET confidence = 'finalized' WHERE block_number = 100")
	require.NoError(t, err)

	// (2) The real MarkOrphaned, in its own transaction.
	type result struct {
		rows int
		err  error
	}
	done := make(chan result, 1)
	go func() {
		var rows int
		err := s.WithTx(ctx, func(tx *sql.Tx) error {
			var innerErr error
			rows, innerErr = s.MarkOrphaned(ctx, tx, 100, 101)
			return innerErr
		})
		done <- result{rows: rows, err: err}
	}()

	// (3) Wait until that transaction is genuinely blocked on *this*
	// promoter's lock, then release it.
	waitUntilBlockedBy(t, s, promoterPID)
	require.NoError(t, promoter.Commit())

	// (4) MarkOrphaned must refuse rather than report a quietly reduced count.
	got := <-done
	require.Error(t, got.err, "a partially-applied orphaning must not be reported as success")
	assert.Contains(t, got.err.Error(), "finalized")
	assert.Equal(t, 0, got.rows, "no count may be reported alongside an error")

	// Nothing may be left half-done: the transaction rolled back, so both
	// rows are still canonical and both blocks rows still exist.
	for _, n := range []uint64{100, 101} {
		var status string
		require.NoError(t, s.DB.QueryRowContext(ctx,
			"SELECT status FROM swap_events WHERE block_number = $1", n).Scan(&status))
		assert.Equalf(t, "canonical", status, "block %d must be untouched after the abort", n)
	}
	var blockRows int
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT count(*) FROM blocks WHERE block_number BETWEEN 100 AND 101").Scan(&blockRows))
	assert.Equal(t, 2, blockRows, "the blocks DELETE must have rolled back too")

	// And the finalized row itself was never orphaned, which is the
	// invariant all of this protects.
	var confidence string
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT confidence FROM swap_events WHERE block_number = 100").Scan(&confidence))
	assert.Equal(t, "finalized", confidence)
}

// TestMarkOrphaned_UpdatePredicateHoldsEvenIfCallerIgnoresTheError pins
// the *structural* half of the finalized-row guarantee, which the abort
// above deliberately hides.
//
// The abort is the belt: it turns a partially-applied orphaning into a
// loud error so the caller rolls back. `AND confidence <> 'finalized'` on
// the DML is the suspenders: it means the finalized row is never written
// in the first place. Because the belt rolls everything back, a test that
// only checks the final state after a well-behaved caller cannot tell the
// two apart — deleting the predicate would still leave the finalized row
// canonical, via rollback rather than via never being touched.
//
// So this test does what the suspenders exist for: it drives the same
// promotion race, then *commits anyway*, ignoring MarkOrphaned's error the
// way a buggy caller might. If the predicate is missing, block 100 is
// orphaned and that commit makes it permanent.
func TestMarkOrphaned_UpdatePredicateHoldsEvenIfCallerIgnoresTheError(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 100, 101)

	promoter, err := s.DB.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer promoter.Rollback() //nolint:errcheck // no-op once committed below
	promoterPID := backendPID(t, promoter)
	_, err = promoter.ExecContext(ctx,
		"UPDATE swap_events SET confidence = 'finalized' WHERE block_number = 100")
	require.NoError(t, err)

	tx, err := s.DB.BeginTx(ctx, nil)
	require.NoError(t, err)
	// Without this, any FailNow below unwinds the test with tx still open
	// and still holding row locks — and the next test's TRUNCATE in
	// openTestStore then waits on it forever, turning one failing test into
	// a hung suite. Rolling back an already-committed tx is a no-op.
	defer tx.Rollback() //nolint:errcheck

	errCh := make(chan error, 1)
	go func() {
		_, markErr := s.MarkOrphaned(ctx, tx, 100, 101)
		errCh <- markErr
	}()

	waitUntilBlockedBy(t, s, promoterPID)
	require.NoError(t, promoter.Commit())
	require.Error(t, <-errCh, "MarkOrphaned still reports the partial application")

	// The buggy part: commit despite the error.
	require.NoError(t, tx.Commit())

	var status100, status101 string
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT status FROM swap_events WHERE block_number = 100").Scan(&status100))
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT status FROM swap_events WHERE block_number = 101").Scan(&status101))
	assert.Equal(t, "canonical", status100,
		"a finalized row must never be orphaned by the UPDATE itself, error handling notwithstanding")
	assert.Equal(t, "orphaned", status101, "the non-finalized row in range was still orphaned")
}

// TestMarkOrphaned_DeletePredicateHoldsEvenIfCallerIgnoresTheError is the
// blocks-table twin of the test above, and it exists because the blocks
// half of the immutability invariant was otherwise resting entirely on the
// upfront guard — the one thing this race is defined to slip past.
// Deleting `AND confidence <> 'finalized'` from the DELETE left the whole
// store suite green until this test was added.
//
// Same construction, one difference: the promoter locks the *blocks* row.
// MarkOrphaned's swap_events UPDATE is unaffected and runs straight
// through; it is the DELETE that blocks, which is precisely the statement
// under test. A finalized block's row must survive, because deleting it
// would erase a height the chain has promised is permanent — and unlike
// swap_events rows, which are only relabelled, a deleted blocks row is
// gone.
func TestMarkOrphaned_DeletePredicateHoldsEvenIfCallerIgnoresTheError(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 100, 101)

	promoter, err := s.DB.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer promoter.Rollback() //nolint:errcheck // no-op once committed below
	promoterPID := backendPID(t, promoter)
	_, err = promoter.ExecContext(ctx,
		"UPDATE blocks SET confidence = 'finalized' WHERE block_number = 100")
	require.NoError(t, err)

	tx, err := s.DB.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback() //nolint:errcheck // see the sibling test: a leaked tx hangs the next TRUNCATE

	errCh := make(chan error, 1)
	go func() {
		_, markErr := s.MarkOrphaned(ctx, tx, 100, 101)
		errCh <- markErr
	}()

	waitUntilBlockedBy(t, s, promoterPID)
	require.NoError(t, promoter.Commit())
	require.Error(t, <-errCh, "MarkOrphaned still reports the partial application")

	// The buggy part: commit despite the error.
	require.NoError(t, tx.Commit())

	var has100, has101 int
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT count(*) FROM blocks WHERE block_number = 100").Scan(&has100))
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT count(*) FROM blocks WHERE block_number = 101").Scan(&has101))
	assert.Equal(t, 1, has100,
		"a finalized blocks row must never be deleted by the DELETE itself, error handling notwithstanding")
	assert.Equal(t, 0, has101, "the non-finalized blocks row in range was still deleted")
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
			if _, _, err := AppendSwapEvent(ctx, tx, newEvent); err != nil {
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
