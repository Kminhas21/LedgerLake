package store

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestAppendAndQuerySwapEvent exercises AppendBlock and AppendSwapEvent
// together against a real Postgres instance: it writes one block and one
// swap event inside a single transaction, then reads the row back to
// confirm the values round-trip and that new rows default to the
// 'canonical' status swap_events.status starts every row in.
func TestAppendAndQuerySwapEvent(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	err := s.WithTx(ctx, func(tx *sql.Tx) error {
		if err := AppendBlock(ctx, tx, newTestBlock(100)); err != nil {
			return err
		}
		_, _, err := AppendSwapEvent(ctx, tx, newTestSwapEvent(100, 0))
		return err
	})
	require.NoError(t, err)

	rows, err := s.DB.QueryContext(ctx,
		"SELECT block_number, block_hash, status FROM swap_events WHERE block_number=100")
	require.NoError(t, err)
	defer rows.Close()
	count := 0
	for rows.Next() {
		var n uint64
		var h, st string
		require.NoError(t, rows.Scan(&n, &h, &st))
		assert.Equal(t, uint64(100), n)
		assert.Equal(t, "canonical", st)
		count++
	}
	assert.Equal(t, 1, count)
}

// TestAppendSwapEvent_DoesNotDependOnBlocksRow proves AppendSwapEvent
// stores its own block_hash/parent_hash/block_timestamp rather than
// deriving them from the blocks table by block_number. This matters
// during a reorg: two different blocks can share a block_number, so a
// lookup keyed on block_number alone can silently attach the wrong
// parent hash to a swap (or, as tested here, no parent hash at all if
// AppendBlock was never called for that height). AppendSwapEvent must
// still succeed and must store the values the caller passed in.
func TestAppendSwapEvent_DoesNotDependOnBlocksRow(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	ev := newTestSwapEvent(200, 0)
	// No AppendBlock(200) call: the blocks table has no row for height 200.
	err := s.WithTx(ctx, func(tx *sql.Tx) error {
		_, _, err := AppendSwapEvent(ctx, tx, ev)
		return err
	})
	require.NoError(t, err)

	var parentHash string
	var ts time.Time
	err = s.DB.QueryRowContext(ctx,
		"SELECT parent_hash, block_timestamp FROM swap_events WHERE block_number=200").
		Scan(&parentHash, &ts)
	require.NoError(t, err)
	assert.Equal(t, ev.ParentHash, parentHash)
	assert.WithinDuration(t, ev.BlockTimestamp, ts, time.Second)
}

// TestAppendSwapEvent_ReAdoptedBlockIsRestoredToCanonical proves a chain
// that returns to a fork it abandoned gets its data back.
//
// Orphaning is not permanent by nature — it records which fork lost, and
// forks that lost can win again. When they do, the losing fork's rows are
// re-delivered under the very same block_hash, and a block hash names
// exactly one block on exactly one fork, so this is proof and not a guess.
// Without the restore, the chain that won would keep its own trades
// labelled as the loser's, at a height whose blocks row says canonical and
// whose swap rows say orphaned — a disagreement nothing later could
// detect, let alone repair.
//
// The returned count has to tell the truth about it either way: 1 when a
// row was actually restored (that write deserves its commit_log version),
// 0 for an ordinary re-delivery that changed nothing.
func TestAppendSwapEvent_ReAdoptedBlockIsRestoredToCanonical(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 1, 3)

	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		_, err := s.MarkOrphaned(ctx, tx, 2, 3)
		return err
	}))
	require.Equal(t, "orphaned", swapStatus(t, s, newTestBlock(3).Hash))

	// The same block, re-ingested because its fork became canonical again.
	var inserted, restored int
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		inserted, restored, err = AppendSwapEvent(ctx, tx, newTestSwapEvent(3, 0))
		return err
	}))
	assert.Equal(t, 0, inserted, "the row already existed, so nothing was appended")
	assert.Equal(t, 1, restored, "restoring a row is a real write, reported as its own outcome")
	assert.Equal(t, "canonical", swapStatus(t, s, newTestBlock(3).Hash))

	// Height 2 was never re-delivered, so it stays orphaned: the restore is
	// driven by the block hash arriving again, not by anything broader.
	assert.Equal(t, "orphaned", swapStatus(t, s, newTestBlock(2).Hash))

	// And a second delivery of the now-canonical row changes nothing.
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		inserted, restored, err = AppendSwapEvent(ctx, tx, newTestSwapEvent(3, 0))
		return err
	}))
	assert.Equal(t, 0, inserted)
	assert.Equal(t, 0, restored)

	var rows int
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT count(*) FROM swap_events WHERE block_number = 3").Scan(&rows))
	assert.Equal(t, 1, rows, "no duplicate row was ever created")
}

// TestAppendSwapEvent_RestoreNeverTouchesAFinalizedRow pins the structural
// half of the finalized-immutability rule on the one write that was missing
// it.
//
// Every other statement that writes swap_events.status carries
// `confidence <> 'finalized'` on the statement itself, not just in a guard
// the caller is trusted to have run (see MarkOrphaned). The restore added
// by the un-orphaning path did not, which made it the one place a finalized
// row could be rewritten.
//
// The fixture is unreachable through the code — MarkOrphaned refuses to
// orphan a finalized row in the first place — so it is built with direct
// SQL. That is the point: the predicate exists for the state no caller is
// supposed to be able to produce.
func TestAppendSwapEvent_RestoreNeverTouchesAFinalizedRow(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 1, 3)

	_, err := s.DB.ExecContext(ctx,
		"UPDATE swap_events SET status = 'orphaned', confidence = 'finalized' WHERE block_number = 3")
	require.NoError(t, err)

	var inserted, restored int
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		inserted, restored, err = AppendSwapEvent(ctx, tx, newTestSwapEvent(3, 0))
		return err
	}))
	assert.Equal(t, 0, inserted)
	assert.Equal(t, 0, restored, "a finalized row is immutable, so nothing was restored")
	assert.Equal(t, "orphaned", swapStatus(t, s, newTestBlock(3).Hash),
		"the DML itself must exclude finalized rows, not rely on a caller-side guard")
}

// swapStatus reads the status of the one swap row belonging to a block
// hash.
func swapStatus(t *testing.T, s *Store, blockHash string) string {
	t.Helper()
	var st string
	require.NoError(t, s.DB.QueryRowContext(context.Background(),
		"SELECT status FROM swap_events WHERE block_hash = $1", blockHash).Scan(&st))
	return st
}

// TestAppendSwapEvent_DuplicateIsNoOp proves the UNIQUE (block_hash,
// log_index) constraint plus ON CONFLICT makes AppendSwapEvent
// safe to call twice for the same log — this is what protects the
// ingestor against inserting duplicate rows if it re-delivers a log it
// already processed (e.g. after a reconnect-triggered gap backfill
// re-fetches a block it had already ingested).
func TestAppendSwapEvent_DuplicateIsNoOp(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	ev := newTestSwapEvent(300, 0)
	insert := func() (int, error) {
		var inserted int
		err := s.WithTx(ctx, func(tx *sql.Tx) error {
			var err error
			inserted, _, err = AppendSwapEvent(ctx, tx, ev)
			return err
		})
		return inserted, err
	}

	// The returned count is what tells a caller whether anything actually
	// changed. The pipeline uses it to decide whether the append deserves a
	// commit_log version, and a permanent version claiming a write that
	// inserted nothing would misdescribe the ledger's history forever.
	inserted, err := insert()
	require.NoError(t, err)
	assert.Equal(t, 1, inserted)

	inserted, err = insert()
	require.NoError(t, err)
	assert.Equal(t, 0, inserted, "a redelivered log inserts nothing the second time")

	var count int
	err = s.DB.QueryRowContext(ctx,
		"SELECT count(*) FROM swap_events WHERE block_number=300").Scan(&count)
	require.NoError(t, err)
	assert.Equal(t, 1, count)
}

// TestRecordCommit_ReturnsIncreasingVersionIDs inserts two commit_log rows
// and checks each gets a monotonically increasing version_id —
// commit_log is LedgerLake's append-only version history, so each call
// must produce a new id, never reuse or update an existing one. This is
// the pre-existing behaviour the task's change to parent_version_id
// derivation must not disturb.
func TestRecordCommit_ReturnsIncreasingVersionIDs(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	start, end := uint64(100), uint64(100)
	var firstID, secondID int64
	err := s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		firstID, err = RecordCommit(ctx, tx, "swap_events", "append", &start, &end, 1)
		return err
	})
	require.NoError(t, err)

	err = s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		secondID, err = RecordCommit(ctx, tx, "swap_events", "append", &start, &end, 1)
		return err
	})
	require.NoError(t, err)

	assert.Greater(t, secondID, firstID)
}

// TestRecordCommit_AllFourOperationsRoundTrip checks that RecordCommit's
// pre-existing behaviour — accepting each of the four operations the
// commit_log_operation_check CHECK constraint allows, and faithfully
// storing affected_row_count — survived this task's change to how
// parent_version_id is derived (the INSERT's shape changed; what it
// stores for every other column must not have).
func TestRecordCommit_AllFourOperationsRoundTrip(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	start, end := uint64(1), uint64(1)

	for i, op := range []string{"append", "rollback", "restore", "schema_change"} {
		rows := i + 1
		var id int64
		require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
			var err error
			id, err = RecordCommit(ctx, tx, "swap_events", op, &start, &end, rows)
			return err
		}))

		var gotOp string
		var gotRows int
		require.NoError(t, s.DB.QueryRowContext(ctx,
			"SELECT operation, affected_row_count FROM commit_log WHERE version_id = $1", id,
		).Scan(&gotOp, &gotRows))
		assert.Equal(t, op, gotOp)
		assert.Equal(t, rows, gotRows)
	}
}

// commitParent reads back the parent_version_id RecordCommit derived for
// a given version_id, as a nullable int64 so the root-of-chain case
// (NULL) is distinguishable from "points at version 0", which is not a
// value version_id (a BIGSERIAL starting at 1) can ever take.
func commitParent(t *testing.T, s *Store, versionID int64) sql.NullInt64 {
	t.Helper()
	var parent sql.NullInt64
	require.NoError(t, s.DB.QueryRowContext(context.Background(),
		"SELECT parent_version_id FROM commit_log WHERE version_id = $1", versionID,
	).Scan(&parent))
	return parent
}

// recordCommitFor is a small helper the lineage tests below share: it
// records one 'append' commit_log row for table inside its own
// transaction and returns the new version_id.
func recordCommitFor(t *testing.T, s *Store, table string) int64 {
	t.Helper()
	ctx := context.Background()
	start, end := uint64(1), uint64(1)
	var id int64
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		id, err = RecordCommit(ctx, tx, table, "append", &start, &end, 1)
		return err
	}))
	return id
}

// TestRecordCommit_FirstCommitForATableHasNoParent checks the root of a
// brand-new table's chain: nothing came before it, so parent_version_id
// must be NULL, not some sentinel value.
func TestRecordCommit_FirstCommitForATableHasNoParent(t *testing.T) {
	s := openTestStore(t)

	id := recordCommitFor(t, s, "swap_events")

	parent := commitParent(t, s, id)
	assert.False(t, parent.Valid,
		"the first commit_log row ever written for a table must have a NULL parent_version_id")
}

// TestRecordCommit_SecondCommitForATablePointsAtTheFirst checks the
// simplest non-root link: a table's second commit must name its first as
// its parent.
func TestRecordCommit_SecondCommitForATablePointsAtTheFirst(t *testing.T) {
	s := openTestStore(t)

	firstID := recordCommitFor(t, s, "swap_events")
	secondID := recordCommitFor(t, s, "swap_events")

	parent := commitParent(t, s, secondID)
	require.True(t, parent.Valid, "a table's second commit must have a parent")
	assert.Equal(t, firstID, parent.Int64)
}

// TestRecordCommit_InterleavedTablesEachFollowTheirOwnChain is the test
// that catches a RecordCommit whose parent-deriving subquery lost its
// `WHERE table_name = $1` filter. Commits alternate between two
// unrelated table_name values so that, if the filter were dropped, each
// new row would pick up whichever commit landed most recently overall
// (the *other* table's) instead of the tip of its own chain.
func TestRecordCommit_InterleavedTablesEachFollowTheirOwnChain(t *testing.T) {
	s := openTestStore(t)

	swapFirst := recordCommitFor(t, s, "swap_events")
	blocksFirst := recordCommitFor(t, s, "blocks")
	swapSecond := recordCommitFor(t, s, "swap_events")
	blocksSecond := recordCommitFor(t, s, "blocks")

	assert.False(t, commitParent(t, s, swapFirst).Valid, "swap_events' first commit has no parent")
	assert.False(t, commitParent(t, s, blocksFirst).Valid, "blocks' first commit has no parent")

	swapParent := commitParent(t, s, swapSecond)
	require.True(t, swapParent.Valid)
	assert.Equal(t, swapFirst, swapParent.Int64,
		"swap_events' second commit must point at swap_events' first commit, "+
			"not at blocks' commit that landed in between")

	blocksParent := commitParent(t, s, blocksSecond)
	require.True(t, blocksParent.Valid)
	assert.Equal(t, blocksFirst, blocksParent.Int64,
		"blocks' second commit must point at blocks' first commit, "+
			"not at swap_events' commit that landed in between")
}

// TestRecordCommit_ChainWalkVisitsEveryCommitOnceInDescendingOrder proves
// the feature, not just the mechanism behind it: it records five commits
// for one table, then reconstructs the lineage the way a reader actually
// would — starting from the latest version and following
// parent_version_id back — and checks that walk visits every commit for
// that table exactly once, newest first, and terminates at NULL rather
// than looping or stopping short.
func TestRecordCommit_ChainWalkVisitsEveryCommitOnceInDescendingOrder(t *testing.T) {
	s := openTestStore(t)

	const chainLength = 5
	ids := make([]int64, chainLength)
	for i := range ids {
		ids[i] = recordCommitFor(t, s, "swap_events")
	}

	var walked []int64
	current := ids[len(ids)-1]
	for {
		walked = append(walked, current)
		parent := commitParent(t, s, current)
		if !parent.Valid {
			break
		}
		current = parent.Int64
	}

	expected := make([]int64, len(ids))
	for i, id := range ids {
		expected[len(ids)-1-i] = id
	}
	assert.Equal(t, expected, walked,
		"the walk must visit every commit for the table exactly once, newest first, terminating at the NULL root")
}

// TestRecordCommit_ParentVersionIDForeignKeyIsEnforced checks that the
// self-referencing REFERENCES commit_log(version_id) constraint genuinely
// rejects a nonexistent parent, rather than the schema merely declaring
// one that nothing in practice can violate. RecordCommit itself can never
// produce an invalid parent (it derives one from a row already in the
// table, or NULL), so this bypasses it and inserts directly to prove the
// database — not just the application — is what holds the invariant.
func TestRecordCommit_ParentVersionIDForeignKeyIsEnforced(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	_, err := s.DB.ExecContext(ctx, `
		INSERT INTO commit_log (table_name, operation, affected_row_count, parent_version_id)
		VALUES ('swap_events', 'append', 1, 999999)
	`)
	require.Error(t, err, "a parent_version_id with no matching version_id must be rejected")
	assert.Contains(t, err.Error(), "foreign key",
		"expected a foreign key violation, got: %v", err)
}

// newTestBlock builds a *Block for tests. Block n's hash is derived from n,
// and its parent hash is derived from n-1, so a chain of newTestBlock(n)
// values forms a valid, linkable block sequence.
func newTestBlock(n uint64) *Block {
	return &Block{
		Number:     n,
		Hash:       fmt.Sprintf("0xblock%d", n),
		ParentHash: fmt.Sprintf("0xblock%d", n-1),
		Timestamp:  time.Now(),
	}
}

// newTestSwapEvent builds a *SwapEvent for tests, addressed to the real Base
// Uniswap V3 pool this project indexes.
func newTestSwapEvent(block uint64, logIdx uint) *SwapEvent {
	return &SwapEvent{
		BlockNumber:    block,
		BlockHash:      fmt.Sprintf("0xblock%d", block),
		ParentHash:     fmt.Sprintf("0xblock%d", block-1),
		BlockTimestamp: time.Now(),
		LogIndex:       uint32(logIdx),
		TxHash:         fmt.Sprintf("0xtx%d-%d", block, logIdx),
		Pool:           "0xd0b53d9277642d899df5c87a3966a349a798f224",
		Sender:         "0xsender",
		Amount0:        "1000000",
		Amount1:        "2000000",
		SqrtPX96:       "1771595571142957102971870855",
		Tick:           -5,
		Liquidity:      "1000000000",
	}
}
