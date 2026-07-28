package store

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// blockNumbers extracts the block_number field from a TableAsOfBlock result
// set. The value comes back as whatever integer type the driver chooses for
// a BIGINT scanned into interface{} (pgx's stdlib driver hands back int64),
// so this goes through fmt rather than a hard type assertion — the point of
// the test is the set of heights returned, not the exact Go type behind
// them.
func blockNumbers(t *testing.T, rows []map[string]interface{}) []string {
	t.Helper()
	out := make([]string, len(rows))
	for i, r := range rows {
		v, ok := r["block_number"]
		require.True(t, ok, "row %d missing block_number column", i)
		out[i] = fmt.Sprintf("%v", v)
	}
	return out
}

// TestTableAsOfBlock_ReturnsCanonicalRowsUpToHeight is the brief's core
// scenario: six blocks (100-105), one swap event each, all still canonical.
// Asking as-of 102 must return exactly the three rows at or below that
// height, in block order.
func TestTableAsOfBlock_ReturnsCanonicalRowsUpToHeight(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 100, 105)

	rows, err := s.TableAsOfBlock(ctx, "swap_events", 102)
	require.NoError(t, err)
	require.Len(t, rows, 3)
	assert.Equal(t, []string{"100", "101", "102"}, blockNumbers(t, rows),
		"as-of 102 must include 100-102 and nothing above, in block order")
}

// TestTableAsOfBlock_ExcludesOrphanedRowsBelowHeight is the scenario the
// brief's original test never covered, and the one that actually proves the
// feature: a row that is below the as-of height but was orphaned by a reorg
// must not appear, because TableAsOfBlock answers "what does the chain say
// now", not "what did the chain say back when this height was canonical".
//
// MarkOrphaned and its commit_log rollback row are written in one
// transaction, matching how the rest of the codebase pairs them (see
// TestMarkOrphaned_AtomicWithCommitLog in reorg_store_test.go) — even
// though TableAsOfBlock itself never reads commit_log, a real caller
// orphaning rows always records the rollback alongside it.
func TestTableAsOfBlock_ExcludesOrphanedRowsBelowHeight(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 100, 105)

	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		n, err := s.MarkOrphaned(ctx, tx, 103, 105)
		if err != nil {
			return err
		}
		start, end := uint64(103), uint64(105)
		_, err = RecordCommit(ctx, tx, "swap_events", "rollback", &start, &end, n, nil)
		return err
	}))

	// Ask as-of a height above the orphaned range: 103-105 must be gone
	// even though they are all <= 105, because the chain no longer
	// considers them canonical.
	rows, err := s.TableAsOfBlock(ctx, "swap_events", 105)
	require.NoError(t, err)
	require.Len(t, rows, 3, "the orphaned rows at 103-105 must not reappear just because their height is <= the as-of target")
	assert.Equal(t, []string{"100", "101", "102"}, blockNumbers(t, rows))
}

// TestTableAsOfBlock_BelowEverythingReturnsNoRows proves an as-of height
// below all ingested data returns an empty slice, not an error and not nil
// left implicit — TableAsOfBlock initializes out := []map[string]interface{}{}
// specifically so "nothing yet" and "failed to query" are never confused by
// a caller checking len() without also checking err.
func TestTableAsOfBlock_BelowEverythingReturnsNoRows(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 100, 105)

	rows, err := s.TableAsOfBlock(ctx, "swap_events", 50)
	require.NoError(t, err)
	assert.Empty(t, rows)
}

// TestTableAsOfBlock_UnsupportedTableReturnsError proves the guard that
// scopes this function to swap_events actually fires, rather than silently
// running the swap_events query shape against a table it makes no sense
// for.
func TestTableAsOfBlock_UnsupportedTableReturnsError(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	_, err := s.TableAsOfBlock(ctx, "blocks", 100)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "blocks")
}
