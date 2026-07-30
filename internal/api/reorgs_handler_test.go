package api

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestListReorgs_ReturnsRollbackAndRestoreButNotAppend is the direct test
// for ListReorgs' filter: 'rollback' and 'restore' rows are reorg
// activity, 'append' is ordinary ingestion and must be excluded even
// though it lives in the same table.
func TestListReorgs_ReturnsRollbackAndRestoreButNotAppend(t *testing.T) {
	s := openTestServer(t)
	insertCommit(t, s.DB, "swap_events", "append", 1, 1, 5)
	rollbackID := insertCommit(t, s.DB, "swap_events", "rollback", 3, 5, 2)
	restoreID := insertCommit(t, s.DB, "swap_events", "restore", 3, 4, 1)

	rec := doRequest(s, http.MethodGet, "/reorgs", nil)
	require.Equal(t, http.StatusOK, rec.Code)

	var rows []map[string]interface{}
	decodeBody(t, rec, &rows)
	require.Len(t, rows, 2, "the append row must be excluded")

	var seen []int64
	for _, row := range rows {
		vid, ok := row["version_id"].(float64)
		require.True(t, ok)
		seen = append(seen, int64(vid))
		assert.Containsf(t, []string{"rollback", "restore"}, row["operation"],
			"unexpected operation %v leaked through the filter", row["operation"])
	}
	assert.ElementsMatch(t, []int64{rollbackID, restoreID}, seen)
}

// TestListReorgs_EmptyWhenNothingHasReorged proves the endpoint reports an
// honestly empty history rather than fabricating rows, and returns `[]`
// rather than `null`.
func TestListReorgs_EmptyWhenNothingHasReorged(t *testing.T) {
	s := openTestServer(t)
	insertCommit(t, s.DB, "swap_events", "append", 1, 1, 1)

	rec := doRequest(s, http.MethodGet, "/reorgs", nil)
	require.Equal(t, http.StatusOK, rec.Code)
	assert.JSONEq(t, "[]", rec.Body.String())
}
