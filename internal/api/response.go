package api

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
)

// errorBody is the JSON shape of every non-2xx response this package
// sends. It never varies by endpoint, so a client only has to learn one
// error shape for the whole API.
type errorBody struct {
	Error string `json:"error"`
}

// genericServerError is the only text a 5xx response body ever contains.
// It is a constant, not a parameter threaded through from whatever failed,
// specifically so that forgetting to sanitize a message at some future
// call site cannot leak one: writeError ignores its message argument
// entirely once status is 5xx (see below), so there is no code path left
// by which an internal error's text can reach a client.
const genericServerError = "internal server error"

// writeJSON encodes v as the response body with the given status code and
// the correct content type. It is the one place in this package that
// writes to a http.ResponseWriter's header and status, so every response
// this server sends is JSON, never text/plain or an HTML error page.
func (s *Server) writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		// The status line and headers are already written at this point,
		// so there is nothing left to do but log it — the client has
		// already received a 200 it may now see truncated JSON for. This
		// only happens if the connection drops mid-write or v contains
		// something encoding/json cannot marshal, neither of which any
		// caller in this package can recover from here.
		s.logger.Error("api: failed writing JSON response", "err", err)
	}
}

// writeError sends a JSON {"error": "..."} body.
//
// For status >= 500, message is discarded entirely and replaced with
// genericServerError; internalErr is logged server-side instead. This is
// enforced structurally, not left to callers to remember: a handler that
// (by mistake) passes a raw driver error or an internal package's message
// as `message` for a 500 still cannot leak it, because this function never
// looks at `message` on that path. That is the direct fix for the defect
// in the brief this package replaces (http.Error(w, err.Error(), 500)
// everywhere), which put SQL fragments, driver messages and table names
// directly into 500 response bodies.
//
// For status < 500, message is sent as-is — every 4xx this package returns
// carries a message that was written specifically to be shown (either this
// package's own validation text, or a message internal/query /
// internal/control designed to be user-facing; see query_handler.go and
// views_handler.go). internalErr is ignored on this path since there is
// nothing to hide and therefore nothing to log.
func (s *Server) writeError(w http.ResponseWriter, status int, message string, internalErr error) {
	if status >= 500 {
		s.logger.Error("api: internal error", "status", status, "err", internalErr)
		s.writeJSON(w, status, errorBody{Error: genericServerError})
		return
	}
	s.writeJSON(w, status, errorBody{Error: message})
}

// rowsToMaps drains rows into a slice of column-name-keyed maps, one per
// row, the same shape store.TableAsOfBlock and internal/query.Execute
// already return.
//
// It fully materializes the result before returning rather than streaming
// rows into the response as they are scanned. That matters for
// correctness, not just convenience: an error partway through (a scan
// failure, a dropped connection) after some rows have already been
// written as response bytes cannot be turned into a clean 500 any more —
// the status line and part of a JSON array are already on the wire. Never
// starting to write until every row is safely in memory is what keeps a
// mid-query failure a clean, whole error response instead of truncated,
// invalid JSON with a 200 status.
func rowsToMaps(rows *sql.Rows) ([]map[string]interface{}, error) {
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}

	// Initialised, never nil: "no rows matched" and "the query never ran"
	// must not look alike to a client that only checks whether the array
	// key is present.
	out := []map[string]interface{}{}
	for rows.Next() {
		vals := make([]interface{}, len(cols))
		ptrs := make([]interface{}, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		m := make(map[string]interface{}, len(cols))
		for i, c := range cols {
			m[c] = vals[i]
		}
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// writeRows converts a live *sql.Rows into the JSON response, or a clean
// 500 if reading it fails partway through. Callers still own closing rows
// themselves (defer rows.Close() at the call site) — this function only
// reads from it.
func (s *Server) writeRows(w http.ResponseWriter, rows *sql.Rows) {
	data, err := rowsToMaps(rows)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "", err)
		return
	}
	s.writeJSON(w, http.StatusOK, data)
}

// decodeJSONBody decodes r's body into v, capped at maxBytes, and writes a
// response itself (413 for an oversized body, 400 for anything else that
// fails to decode) on failure — returning false so the caller can simply
// `if !s.decodeJSONBody(...) { return }`.
//
// The cap exists because this is an HTTP server with no auth in front of
// it (see this package's doc comment): without one, a POST body of
// unbounded size is read entirely into memory before json.Decode ever
// gets a chance to reject it. internal/query's grammar cannot express
// anything large enough to need a big request body to begin with — see
// query_handler.go's own comment on its (larger) limit for /query — and
// the control-plane bodies here are two or three short fields, so a small
// cap costs nothing a legitimate caller would ever notice.
func (s *Server) decodeJSONBody(w http.ResponseWriter, r *http.Request, maxBytes int64, v interface{}) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		var mbErr *http.MaxBytesError
		if errors.As(err, &mbErr) {
			s.writeError(w, http.StatusRequestEntityTooLarge,
				"request body exceeds the size limit for this endpoint", nil)
			return false
		}
		s.writeError(w, http.StatusBadRequest, "malformed JSON request body", nil)
		return false
	}
	return true
}
