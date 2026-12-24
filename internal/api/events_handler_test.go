package api

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"strconv"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"miniedge/blockchain/internal/query"
)

// TestListEvents_ReturnsCanonicalOnlyNewestFirst is the direct test for
// ListEvents' status filter and ordering: three canonical swaps and one
// orphaned one are seeded, and the orphaned row must never appear.
func TestListEvents_ReturnsCanonicalOnlyNewestFirst(t *testing.T) {
	s := openTestServer(t)
	insertSwap(t, s.DB, swapRow{block: 1})
	insertSwap(t, s.DB, swapRow{block: 2})
	insertSwap(t, s.DB, swapRow{block: 3})
	insertSwap(t, s.DB, swapRow{block: 4, status: "orphaned"})

	rec := doRequest(s, http.MethodGet, "/events", nil)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "application/json; charset=utf-8", rec.Header().Get("Content-Type"))

	var rows []map[string]interface{}
	decodeBody(t, rec, &rows)
	require.Len(t, rows, 3, "the orphaned row at block 4 must be excluded")

	// Newest first.
	assert.EqualValues(t, 3, rows[0]["block_number"])
	assert.EqualValues(t, 2, rows[1]["block_number"])
	assert.EqualValues(t, 1, rows[2]["block_number"])
}

// TestListEvents_EmptyTableReturnsEmptyArrayNotNull proves "nothing
// matched" comes back as `[]`, not `null` — a client that does
// `for (const e of body)` in JS crashes on null but not on an empty array.
func TestListEvents_EmptyTableReturnsEmptyArrayNotNull(t *testing.T) {
	s := openTestServer(t)
	rec := doRequest(s, http.MethodGet, "/events", nil)
	require.Equal(t, http.StatusOK, rec.Code)
	assert.JSONEq(t, "[]", rec.Body.String())
}

// TestListEventsAsOf_NonNumericSegmentReturns400 is the direct test named
// in this task's brief: /events/{as_of_block} with a non-numeric segment
// must be a 400, not a 500 from a failed database call or a panic from an
// unparsed uint64.
func TestListEventsAsOf_NonNumericSegmentReturns400(t *testing.T) {
	s := openTestServer(t)
	rec := doRequest(s, http.MethodGet, "/events/not-a-number", nil)

	require.Equal(t, http.StatusBadRequest, rec.Code)
	var body errorBody
	decodeBody(t, rec, &body)
	assert.Contains(t, body.Error, "not-a-number")
}

// TestListEventsAsOf_TruncatesAtTheGivenHeight proves the happy path
// actually filters by height, not just that it returns 200.
func TestListEventsAsOf_TruncatesAtTheGivenHeight(t *testing.T) {
	s := openTestServer(t)
	insertSwap(t, s.DB, swapRow{block: 1})
	insertSwap(t, s.DB, swapRow{block: 2})
	insertSwap(t, s.DB, swapRow{block: 3})

	rec := doRequest(s, http.MethodGet, "/events/2", nil)
	require.Equal(t, http.StatusOK, rec.Code)

	var rows []map[string]interface{}
	decodeBody(t, rec, &rows)
	require.Len(t, rows, 2, "block 3 is above the requested height and must be excluded")
	for _, row := range rows {
		bn, ok := row["block_number"].(float64)
		require.True(t, ok)
		assert.LessOrEqualf(t, bn, float64(2), "row above the AS OF height leaked through")
	}
}

// TestListEventsAsOf_DatabaseFailureNeverLeaksTableNames is the direct
// test for the requirement that a 5xx body never contains SQL text or
// table names.
//
// This deliberately does not touch the shared TEST_DATABASE_URL handle —
// closing that mid-test risks interfering with the advisory lock's own
// connection and every other package's tests racing this one (see
// openTestServer's doc comment and internal/testdb's package doc comment).
// Instead it builds a Server around a *sql.DB that can never successfully
// connect (sql.Open does not dial until the first query, so this is safe
// to construct without touching the network or the real test database),
// which fails the real query inside store.TableAsOfBlock exactly the way
// a production database outage would.
func TestListEventsAsOf_DatabaseFailureNeverLeaksTableNames(t *testing.T) {
	badDB, err := sql.Open("pgx", "postgres://nope:nope@127.0.0.1:1/nonexistent?sslmode=disable&connect_timeout=1")
	require.NoError(t, err)
	t.Cleanup(func() { _ = badDB.Close() })
	s := NewServer(badDB, nil)

	rec := doRequest(s, http.MethodGet, "/events/5", nil)
	require.Equal(t, http.StatusInternalServerError, rec.Code)

	var body errorBody
	decodeBody(t, rec, &body)
	assert.Equal(t, genericServerError, body.Error)
	assert.NotContains(t, body.Error, "swap_events")
	assert.NotContains(t, body.Error, "SELECT")
	assert.NotContains(t, body.Error, "sql:")
}

// TestListEventsAsOf_RefusesResultsAboveTheRowCap pins both sides of the
// boundary: exactly the cap is answered in full, one more is refused.
func TestListEventsAsOf_RefusesResultsAboveTheRowCap(t *testing.T) {
	s := openTestServer(t)
	_, err := s.DB.ExecContext(context.Background(), `
		INSERT INTO swap_events
		  (block_number, block_hash, parent_hash, log_index, tx_hash, pool_address,
		   sender, amount0, amount1, sqrt_price_x96, tick, liquidity, block_timestamp)
		SELECT n, 'h' || n, 'p', 0, 't', $1, '0xsender', 1, -1, 1, 0, 1, now()
		FROM generate_series(1, $2::int) AS n
	`, testPool, query.MaxRows+1)
	require.NoError(t, err)

	rec := doRequest(s, http.MethodGet, fmt.Sprintf("/events/%d", query.MaxRows), nil)
	require.Equal(t, http.StatusOK, rec.Code)
	var rows []map[string]interface{}
	decodeBody(t, rec, &rows)
	assert.Len(t, rows, query.MaxRows)

	rec = doRequest(s, http.MethodGet, fmt.Sprintf("/events/%d", query.MaxRows+1), nil)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	var body errorBody
	decodeBody(t, rec, &body)
	assert.Contains(t, body.Error, strconv.Itoa(query.MaxRows))
	assert.Contains(t, body.Error, "POST /query")
	assert.Contains(t, body.Error, "block_number >=")
}
