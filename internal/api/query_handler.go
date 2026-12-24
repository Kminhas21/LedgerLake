package api

import (
	"context"
	"errors"
	"net/http"
	"time"

	"miniedge/blockchain/internal/query"
)

// maxQuerySQLBytes bounds the request body /query will read. internal/query's
// grammar (parser.go's doc comment has the whole of it) is one SELECT with
// no subqueries, no joins and no OR — there is no legitimate query text
// that needs to be large, so this exists purely to stop a body of
// unbounded size being read into memory before Parse ever gets a chance to
// reject it. 64KiB is generous for a statement this grammar can express
// (a WHERE clause with thousands of ANDed filters would still fit many
// times over) while remaining a trivial amount of memory per request.
const maxQuerySQLBytes = 64 << 10

// queryTimeout bounds how long one /query request may run against
// Postgres. The grammar is SELECT-only, so it cannot be used to hold a
// write lock or block another writer — but an unbounded WHERE-less scan
// over a growing table, or a Postgres instance under load, can still tie
// up a connection indefinitely without one. internal/query's own MaxRows
// caps how much data comes back; this caps how long the server will wait
// for it. The GET routes use the same bound (see withQueryDeadline).
const queryTimeout = 10 * time.Second

// queryRequest is the POST /query request body: one SQL statement,
// nothing else. There is no dialect selector, no parameter binding, no
// pagination token — the grammar internal/query.Parse accepts is the
// entire surface, and AS OF is spelled inside the SQL text itself.
type queryRequest struct {
	SQL string `json:"sql"`
}

// RunQuery parses and executes one read-only SELECT against swap_events.
//
// It never returns a bare 500 with internal/query's own message: that
// package deliberately writes excellent, specific, user-facing errors
// ("unknown column X; swap_events has: ...", "status cannot be filtered",
// "too many rows") — see internal/query's and internal/query/executor.go's
// doc comments — and those are exactly what a caller needs to see to fix
// their query, so they come back as 400s with the message intact. A
// genuine database failure (a dropped connection, a scan error) is
// distinguished from those with errors.Is against internal/query's
// sentinels (ErrInvalidQuery, ErrTooManyRows) rather than by matching on
// message text, which is this package's error-classification rule
// throughout (see this package's doc comment). Only a genuine failure
// becomes a 500, and even then the client sees only the generic message —
// see writeError.
func (s *Server) RunQuery(w http.ResponseWriter, r *http.Request) {
	var req queryRequest
	if !s.decodeJSONBody(w, r, maxQuerySQLBytes, &req) {
		return
	}

	q, err := query.Parse(req.SQL)
	if err != nil {
		// Parse never touches the database — every error it can return is
		// about the text the caller sent, so it is always a 400.
		s.writeError(w, http.StatusBadRequest, err.Error(), nil)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), queryTimeout)
	defer cancel()

	rows, err := query.Execute(ctx, s.DB, q)
	if err != nil {
		if errors.Is(err, query.ErrInvalidQuery) || errors.Is(err, query.ErrTooManyRows) {
			s.writeError(w, http.StatusBadRequest, err.Error(), nil)
			return
		}
		s.writeError(w, http.StatusInternalServerError, "", err)
		return
	}

	s.writeJSON(w, http.StatusOK, rows)
}
