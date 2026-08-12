package api

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestGetTable_ReportsRowCountAndLatestCommit is the direct positive case:
// seed two canonical swaps, one orphaned swap (which must not count), and
// two commit_log rows for swap_events, and check the response names the
// most recent one.
func TestGetTable_ReportsRowCountAndLatestCommit(t *testing.T) {
	s := openTestServer(t)
	insertSwap(t, s.DB, swapRow{block: 1})
	insertSwap(t, s.DB, swapRow{block: 2})
	insertSwap(t, s.DB, swapRow{block: 3, status: "orphaned"})
	insertCommit(t, s.DB, "swap_events", "append", 1, 1, 1)
	latest := insertCommit(t, s.DB, "swap_events", "append", 2, 2, 1)

	rec := doRequest(s, http.MethodGet, "/tables/swap_events", nil)
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "application/json; charset=utf-8", rec.Header().Get("Content-Type"))

	var got tableInfo
	decodeBody(t, rec, &got)
	assert.Equal(t, "swap_events", got.Table)
	assert.EqualValues(t, 2, got.RowCount, "the orphaned row must not be counted")
	require.NotNil(t, got.LatestCommit)
	assert.Equal(t, latest, got.LatestCommit.VersionID)
	assert.Equal(t, "append", got.LatestCommit.Operation)
}

// TestGetTable_TableWithNoCommitHistoryOmitsIt proves materialized_views
// (which commit_log has never versioned — see tablesWithCommitHistory's
// doc comment) reports latest_commit as absent, not as a zero-valued
// commitLogEntry that would misleadingly claim version_id 0 exists.
func TestGetTable_TableWithNoCommitHistoryOmitsIt(t *testing.T) {
	s := openTestServer(t)
	registerView(t, s.DB, "price", 1, "canary", 10)

	rec := doRequest(s, http.MethodGet, "/tables/materialized_views", nil)
	require.Equal(t, http.StatusOK, rec.Code)

	var got tableInfo
	decodeBody(t, rec, &got)
	assert.EqualValues(t, 1, got.RowCount)
	assert.Nil(t, got.LatestCommit)

	// The raw body must not even contain the key — omitempty, not null.
	assert.NotContains(t, rec.Body.String(), "latest_commit")
}

// TestGetTable_BlocksNeverReportsCommitHistory pins the contract
// tablesWithCommitHistory's doc comment now states: commit_log versions the
// swap_events ledger and nothing else. chain.Pipeline writes every one of
// its commit_log rows with table_name 'swap_events' (see its OnBlock doc
// comment: "The blocks row itself gets no commit_log entry"), so a
// commit_log row naming 'blocks' is not something this system produces —
// and /tables/blocks must not imply it does by querying for one.
//
// The row seeded below is therefore deliberately impossible in production:
// it exists only to prove this endpoint does not go looking.
func TestGetTable_BlocksNeverReportsCommitHistory(t *testing.T) {
	s := openTestServer(t)
	insertCommit(t, s.DB, "blocks", "append", 1, 1, 1)

	rec := doRequest(s, http.MethodGet, "/tables/blocks", nil)
	require.Equal(t, http.StatusOK, rec.Code)

	var got tableInfo
	decodeBody(t, rec, &got)
	assert.Equal(t, "blocks", got.Table)
	assert.Nil(t, got.LatestCommit)
	assert.NotContains(t, rec.Body.String(), "latest_commit")
}

// TestGetTable_UnknownTableReturns404WithoutTouchingSQL is the security
// property this handler exists to enforce: a table name from the URL path
// must never be spliced into a query, so an attempt to probe an arbitrary
// Postgres catalog table is refused before any SQL involving it runs.
func TestGetTable_UnknownTableReturns404WithoutTouchingSQL(t *testing.T) {
	s := openTestServer(t)
	rec := doRequest(s, http.MethodGet, "/tables/pg_shadow", nil)
	require.Equal(t, http.StatusNotFound, rec.Code)

	var body errorBody
	decodeBody(t, rec, &body)
	assert.Contains(t, body.Error, "pg_shadow")
}
