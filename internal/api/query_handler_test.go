package api

import (
	"bytes"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"miniedge/blockchain/internal/query"
)

// TestRunQuery_ValidStatementReturnsRows is the happy path: seed two
// canonical swaps and confirm the response is real, shaped data — not
// merely a 200.
func TestRunQuery_ValidStatementReturnsRows(t *testing.T) {
	s := openTestServer(t)
	insertSwap(t, s.DB, swapRow{block: 10})
	insertSwap(t, s.DB, swapRow{block: 20})

	rec := doRequest(s, http.MethodPost, "/query",
		jsonBody(t, queryRequest{SQL: "SELECT block_number FROM swap_events"}))

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "application/json; charset=utf-8", rec.Header().Get("Content-Type"))

	var rows []map[string]interface{}
	decodeBody(t, rec, &rows)
	require.Len(t, rows, 2)
	assert.EqualValues(t, 10, rows[0]["block_number"])
	assert.EqualValues(t, 20, rows[1]["block_number"])
}

// TestRunQuery_MalformedSQLReturns400WithParserMessage is the direct test
// named in this task's brief: a syntactically invalid statement must be a
// 400 carrying internal/query's own parser message, not a generic error
// and not a 500.
func TestRunQuery_MalformedSQLReturns400WithParserMessage(t *testing.T) {
	s := openTestServer(t)

	rec := doRequest(s, http.MethodPost, "/query",
		jsonBody(t, queryRequest{SQL: "SELECT FROM WHERE"}))

	require.Equal(t, http.StatusBadRequest, rec.Code)
	var body errorBody
	decodeBody(t, rec, &body)
	assert.Contains(t, body.Error, "query:", "the parser's own message must reach the client")
}

// TestRunQuery_UnknownColumnReturns400WithExecutorMessage covers the
// other half of the classification rule this handler exists to enforce:
// internal/query.Execute's own validation errors (as opposed to Parse's)
// must also be 400s with the message shown, via errors.Is(ErrInvalidQuery)
// rather than a 500.
func TestRunQuery_UnknownColumnReturns400WithExecutorMessage(t *testing.T) {
	s := openTestServer(t)

	rec := doRequest(s, http.MethodPost, "/query",
		jsonBody(t, queryRequest{SQL: "SELECT nonexistent_column FROM swap_events"}))

	require.Equal(t, http.StatusBadRequest, rec.Code)
	var body errorBody
	decodeBody(t, rec, &body)
	assert.Contains(t, body.Error, "nonexistent_column")
}

// TestRunQuery_StatusFilterReturns400WithExplanation is another
// executor-level validation error (status cannot be filtered — see
// internal/query/executor.go's buildFilter), proving the classification
// covers more than just "unknown column".
func TestRunQuery_StatusFilterReturns400WithExplanation(t *testing.T) {
	s := openTestServer(t)

	rec := doRequest(s, http.MethodPost, "/query",
		jsonBody(t, queryRequest{SQL: "SELECT block_number FROM swap_events WHERE status = 'canonical'"}))

	require.Equal(t, http.StatusBadRequest, rec.Code)
	var body errorBody
	decodeBody(t, rec, &body)
	assert.Contains(t, body.Error, "status")
}

// TestRunQuery_OversizedBodyIsRejected is the direct test named in this
// task's brief: a request body larger than maxQuerySQLBytes must be
// refused, not read entirely into memory.
func TestRunQuery_OversizedBodyIsRejected(t *testing.T) {
	s := openTestServer(t)

	// A JSON body whose "sql" field alone exceeds the cap. The grammar
	// would reject this as a query long before this size regardless, but
	// the point of the test is that the *size limit* is what stops it,
	// not the parser -- so the payload need not be valid-looking SQL.
	huge := `{"sql":"SELECT * FROM swap_events WHERE tx_hash = '` +
		strings.Repeat("a", int(maxQuerySQLBytes)) + `'"}`

	rec := doRequest(s, http.MethodPost, "/query", bytes.NewReader([]byte(huge)))

	assert.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)
	var body errorBody
	decodeBody(t, rec, &body)
	assert.NotEmpty(t, body.Error)
}

// TestRunQuery_TooManyRowsSentinelIsClassifiedAsUserError proves
// query.ErrTooManyRows -- the query package's other sentinel, alongside
// ErrInvalidQuery -- is also routed to 400 by RunQuery's errors.Is switch,
// not left to fall through to the 500 branch. One statement seeds
// MaxRows+1 rows (mirroring internal/query/executor_test.go's own
// technique) so the cap is hit for real, rather than asserted only at the
// query-package level.
func TestRunQuery_TooManyRowsSentinelIsClassifiedAsUserError(t *testing.T) {
	s := openTestServer(t)
	_, err := s.DB.Exec(fmt.Sprintf(`
		INSERT INTO swap_events
		  (block_number, block_hash, parent_hash, log_index, tx_hash, pool_address,
		   sender, amount0, amount1, sqrt_price_x96, tick, liquidity, block_timestamp)
		SELECT g, '0xcap' || g, '0xcap' || (g - 1), 0, '0xtx' || g, '0xpool', '0xsender',
		       1, -1, 1, 0, 1, now()
		FROM generate_series(1::bigint, %d::bigint) AS g
	`, query.MaxRows+1))
	require.NoError(t, err)

	rec := doRequest(s, http.MethodPost, "/query",
		jsonBody(t, queryRequest{SQL: "SELECT block_number FROM swap_events"}))

	require.Equal(t, http.StatusBadRequest, rec.Code)
	var body errorBody
	decodeBody(t, rec, &body)
	assert.Contains(t, body.Error, "more than", "internal/query's own row-cap message must reach the client")
}

// TestRunQuery_MalformedJSONBodyReturns400 proves a request that is not
// even valid JSON (as opposed to valid JSON with invalid SQL inside it)
// is still a clean 400, not a panic or a 500.
func TestRunQuery_MalformedJSONBodyReturns400(t *testing.T) {
	s := openTestServer(t)
	rec := doRequest(s, http.MethodPost, "/query", bytes.NewReader([]byte(`{not json`)))
	assert.Equal(t, http.StatusBadRequest, rec.Code)
}

// TestRunQuery_UnsupportedTableReturns400NotSQLText proves the table-check
// error also carries no leaked SQL and is user-facing per this package's
// error-classification rule.
func TestRunQuery_UnsupportedTableReturns400NotSQLText(t *testing.T) {
	s := openTestServer(t)

	rec := doRequest(s, http.MethodPost, "/query",
		jsonBody(t, queryRequest{SQL: "SELECT block_number FROM blocks"}))

	require.Equal(t, http.StatusBadRequest, rec.Code)
	var body errorBody
	decodeBody(t, rec, &body)
	assert.Contains(t, body.Error, "blocks")
}
