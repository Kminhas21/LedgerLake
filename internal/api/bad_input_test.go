package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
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

func TestEventsAndViews_BadValuesReturn400(t *testing.T) {
	s := openTestServer(t)
	for name, tc := range map[string]struct {
		method, path string
		body         any
		wantMsg      string
	}{
		"event height above int8":   {http.MethodGet, "/events/9223372036854775808", nil, "as_of_block"},
		"output version above int4": {http.MethodGet, "/views/price/output?version=2147483648", nil, "version"},
		"promote version above int4": {http.MethodPost, "/views/price/promote",
			promoteRequest{Version: 2147483648, RolloutPct: 50}, "version"},
		"rollback version above int4": {http.MethodPost, "/views/price/rollback",
			rollbackRequest{Version: 2147483648, Reason: "x"}, "version"},
		"NUL in registered view name": {http.MethodPost, "/views",
			map[string]any{"view_name": "a\x00b", "kind": "price"}, "view_name"},
		"NUL in registered params": {http.MethodPost, "/views",
			map[string]any{"view_name": "a", "kind": "price", "params": map[string]any{"p": "a\x00b"}}, "params"},
		"NUL in output view name":    {http.MethodGet, "/views/a%00b/output?version=1", nil, "view name"},
		"invalid UTF-8 in view name": {http.MethodGet, "/views/a%FFb/output?version=1", nil, "view name"},
		"NUL in promote view name": {http.MethodPost, "/views/a%00b/promote",
			promoteRequest{Version: 1, RolloutPct: 50}, "view name"},
		"NUL in rollback view name": {http.MethodPost, "/views/a%00b/rollback",
			rollbackRequest{Version: 1, Reason: "x"}, "view name"},
		"NUL in rollback reason": {http.MethodPost, "/views/price/rollback",
			rollbackRequest{Version: 1, Reason: "a\x00b"}, "reason"},
	} {
		t.Run(name, func(t *testing.T) {
			assertBadRequest(t, s, tc.method, tc.path, tc.body, tc.wantMsg)
		})
	}
}

// Postgres refuses a bad TimeZone with SQLSTATE 22023 while connecting. That is
// our configuration, not the caller's value, and its text names the DB user,
// database and host.
func TestRunQuery_ConnectFailureWithDataExceptionCodeStaysFixed500(t *testing.T) {
	openTestServer(t) // skips without a database, and holds the test lock
	cfg, err := pgx.ParseConfig(os.Getenv("TEST_DATABASE_URL"))
	require.NoError(t, err)
	breakConnect := false
	db := stdlib.OpenDB(*cfg, stdlib.OptionBeforeConnect(func(_ context.Context, c *pgx.ConnConfig) error {
		if breakConnect {
			c.RuntimeParams["timezone"] = "Mars/Base"
		}
		return nil
	}))
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxIdleConns(0) // every statement connects afresh
	s := NewServer(db, nil)
	body := queryRequest{SQL: "SELECT block_number FROM swap_events"}

	rec := doRequest(s, http.MethodPost, "/query", jsonBody(t, body)) // primes the schema cache
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	breakConnect = true
	rec = doRequest(s, http.MethodPost, "/query", jsonBody(t, body))

	require.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
	var got errorBody
	decodeBody(t, rec, &got)
	assert.Equal(t, genericServerError, got.Error)
}

// jsonb refuses a number beyond NUMERIC's range; no escape check would catch it.
func TestRegisterView_OversizedNumberInParamsReturns400(t *testing.T) {
	s := openTestServer(t)
	assertBadRequest(t, s, http.MethodPost, "/views",
		map[string]any{"view_name": "a", "kind": "price", "params": json.RawMessage(`{"p":1e200000}`)}, "params")
}
