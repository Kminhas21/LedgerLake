package api

import (
	"database/sql"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// assertBadRequest checks for a 400 whose body names what was wrong.
func assertBadRequest(t *testing.T, s *Server, method, path string, body any, wantMsg string) {
	t.Helper()
	rec := doRequest(s, method, path, nil)
	if body != nil {
		rec = doRequest(s, method, path, jsonBody(t, body))
	}
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
	var got errorBody
	decodeBody(t, rec, &got)
	assert.Contains(t, got.Error, wantMsg)
}

func TestRunQuery_BadValuesReturn400(t *testing.T) {
	s := openTestServer(t)
	for name, tc := range map[string]struct{ clause, wantMsg string }{
		"int4 overflow":       {"WHERE log_index = 2147483648", "log_index"},
		"int4 underflow":      {"WHERE tick < -2147483649", "tick"},
		"int8 overflow":       {"WHERE block_number = 9223372036854775808", "block_number"},
		"quoted int8":         {"WHERE id > '99999999999999999999'", "id"},
		"numeric overflow":    {"WHERE amount0 > 0." + strings.Repeat("1", 20000), "query:"},
		"NUL in text":         {"WHERE tx_hash = 'a\x00b'", "NUL"},
		"NUL in timestamp":    {"WHERE block_timestamp > '2024\x00'", "NUL"},
		"malformed timestamp": {"WHERE block_timestamp > 'yesterdayish'", "yesterdayish"},
		"impossible date":     {"WHERE block_timestamp > '2024-02-30'", "2024-02-30"},
		"unknown time zone":   {"WHERE block_timestamp > '2024-01-01 00:00 Mars/Base'", "mars/base"},
		"AS OF above int8":    {"AS OF 9223372036854775808", "AS OF"},
	} {
		t.Run(name, func(t *testing.T) {
			assertBadRequest(t, s, http.MethodPost, "/query",
				queryRequest{SQL: "SELECT block_number FROM swap_events " + tc.clause}, tc.wantMsg)
		})
	}
}

// The boundary values and the looser timestamp spellings Postgres takes must
// keep working: validation may only refuse what already failed.
func TestRunQuery_ValidEdgeValuesStillReturn200(t *testing.T) {
	s := openTestServer(t)
	for _, clause := range []string{
		"WHERE log_index <= 2147483647 AND tick >= -2147483648",
		"WHERE block_number <= 9223372036854775807",
		"AS OF 9223372036854775807",
		"WHERE block_timestamp > '2024-01-01'",
		"WHERE block_timestamp > '2024-01-01 12:30:00.5+02'",
		"WHERE block_timestamp > 'January 8, 1999'",
		"WHERE block_timestamp > 'epoch'",
		"WHERE block_timestamp < 'infinity'",
		"WHERE block_timestamp < 'now'",
	} {
		rec := doRequest(s, http.MethodPost, "/query",
			jsonBody(t, queryRequest{SQL: "SELECT block_number FROM swap_events " + clause}))
		assert.Equal(t, http.StatusOK, rec.Code, "%s: %s", clause, rec.Body.String())
	}
}

func TestRunQuery_DatabaseFailureStillReturnsFixed500(t *testing.T) {
	badDB, err := sql.Open("pgx", "postgres://nope:nope@127.0.0.1:1/nonexistent?sslmode=disable&connect_timeout=1")
	require.NoError(t, err)
	t.Cleanup(func() { _ = badDB.Close() })

	rec := doRequest(NewServer(badDB, nil), http.MethodPost, "/query",
		jsonBody(t, queryRequest{SQL: "SELECT block_number FROM swap_events"}))

	require.Equal(t, http.StatusInternalServerError, rec.Code)
	var body errorBody
	decodeBody(t, rec, &body)
	assert.Equal(t, genericServerError, body.Error)
}
