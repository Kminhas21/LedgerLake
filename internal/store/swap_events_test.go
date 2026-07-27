package store

import (
	"context"
	"database/sql"
	"fmt"
	"os"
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
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	s, err := Open(context.Background(), dsn)
	require.NoError(t, err)
	defer s.Close()
	ctx := context.Background()
	_, err = s.DB.ExecContext(ctx, "TRUNCATE swap_events, commit_log, blocks RESTART IDENTITY")
	require.NoError(t, err)

	err = s.WithTx(ctx, func(tx *sql.Tx) error {
		if err := AppendBlock(ctx, tx, newTestBlock(100)); err != nil {
			return err
		}
		_, err := AppendSwapEvent(ctx, tx, newTestSwapEvent(100, 0))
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
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	s, err := Open(context.Background(), dsn)
	require.NoError(t, err)
	defer s.Close()
	ctx := context.Background()
	_, err = s.DB.ExecContext(ctx, "TRUNCATE swap_events, commit_log, blocks RESTART IDENTITY")
	require.NoError(t, err)

	ev := newTestSwapEvent(200, 0)
	// No AppendBlock(200) call: the blocks table has no row for height 200.
	err = s.WithTx(ctx, func(tx *sql.Tx) error {
		_, err := AppendSwapEvent(ctx, tx, ev)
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
	var affected int
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		affected, err = AppendSwapEvent(ctx, tx, newTestSwapEvent(3, 0))
		return err
	}))
	assert.Equal(t, 1, affected, "restoring a row is a real write and must be counted as one")
	assert.Equal(t, "canonical", swapStatus(t, s, newTestBlock(3).Hash))

	// Height 2 was never re-delivered, so it stays orphaned: the restore is
	// driven by the block hash arriving again, not by anything broader.
	assert.Equal(t, "orphaned", swapStatus(t, s, newTestBlock(2).Hash))

	// And a second delivery of the now-canonical row changes nothing.
	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		affected, err = AppendSwapEvent(ctx, tx, newTestSwapEvent(3, 0))
		return err
	}))
	assert.Equal(t, 0, affected)

	var rows int
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT count(*) FROM swap_events WHERE block_number = 3").Scan(&rows))
	assert.Equal(t, 1, rows, "no duplicate row was ever created")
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
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	s, err := Open(context.Background(), dsn)
	require.NoError(t, err)
	defer s.Close()
	ctx := context.Background()
	_, err = s.DB.ExecContext(ctx, "TRUNCATE swap_events, commit_log, blocks RESTART IDENTITY")
	require.NoError(t, err)

	ev := newTestSwapEvent(300, 0)
	insert := func() (int, error) {
		var inserted int
		err := s.WithTx(ctx, func(tx *sql.Tx) error {
			var err error
			inserted, err = AppendSwapEvent(ctx, tx, ev)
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

// TestRecordCommit inserts a commit_log row and checks it gets a
// monotonically increasing version_id — commit_log is LedgerLake's append-
// only version history, so each call must produce a new id, never reuse
// or update an existing one.
func TestRecordCommit(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	s, err := Open(context.Background(), dsn)
	require.NoError(t, err)
	defer s.Close()
	ctx := context.Background()
	_, err = s.DB.ExecContext(ctx, "TRUNCATE swap_events, commit_log, blocks RESTART IDENTITY")
	require.NoError(t, err)

	start, end := uint64(100), uint64(100)
	var firstID, secondID int64
	err = s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		firstID, err = RecordCommit(ctx, tx, "swap_events", "append", &start, &end, 1, nil)
		return err
	})
	require.NoError(t, err)

	err = s.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		secondID, err = RecordCommit(ctx, tx, "swap_events", "append", &start, &end, 1, &firstID)
		return err
	})
	require.NoError(t, err)

	assert.Greater(t, secondID, firstID)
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
