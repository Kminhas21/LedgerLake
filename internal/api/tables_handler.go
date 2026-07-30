package api

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
)

// tableRowCountQueries names the SQL that counts rows for each table this
// endpoint will describe. It doubles as the allowlist of table names
// GetTable will answer for.
//
// {name} arrives from the URL path as arbitrary caller-controlled text,
// and a table name cannot be a bind parameter (Postgres has no way to
// parameterise the identifier in `SELECT count(*) FROM $1` — the same
// constraint internal/query's own doc comment explains at length for
// column names in a SELECT list). So the only safe way to answer "how
// many rows does the table named in the URL have" is to never let the
// URL's text reach SQL at all: look it up in this fixed map first, and
// run the literal query string found there — never one built by
// interpolating the caller's spelling into a FROM clause.
//
// swap_events counts only canonical rows, matching every other read in
// this project (see internal/query.Execute's and ListEvents' comments on
// why orphaned rows are reorg history rather than part of the ledger's
// current answer). The other four tables have no such status column and
// are counted outright.
var tableRowCountQueries = map[string]string{
	"swap_events":        "SELECT count(*) FROM swap_events WHERE status = 'canonical'",
	"blocks":             "SELECT count(*) FROM blocks",
	"commit_log":         "SELECT count(*) FROM commit_log",
	"materialized_views": "SELECT count(*) FROM materialized_views",
	"view_output":        "SELECT count(*) FROM view_output",
}

// tablesWithCommitHistory is the subset of tableRowCountQueries that
// commit_log actually records versions for (migrations/001_init.up.sql
// creates commit_log rows keyed by table_name, and only cmd/indexer's
// pipeline writes them, for swap_events and blocks). materialized_views
// and view_output have their own registry/audit trail instead (status,
// rollout_pct and rollback_reason on materialized_views itself) and
// commit_log has never recorded anything for either, so GetTable does not
// pretend otherwise by querying commit_log for them.
var tablesWithCommitHistory = map[string]bool{
	"swap_events": true,
	"blocks":      true,
}

// tableInfo is GetTable's response body: enough to answer "is this table
// still growing, and when did it last change" without exposing a raw SQL
// query surface the way POST /query intentionally does for swap_events.
type tableInfo struct {
	Table        string          `json:"table"`
	RowCount     int64           `json:"row_count"`
	LatestCommit *commitLogEntry `json:"latest_commit,omitempty"`
}

// commitLogEntry mirrors one commit_log row — see
// migrations/001_init.up.sql and store.RecordCommit's doc comment for
// what each operation means.
type commitLogEntry struct {
	VersionID int64     `json:"version_id"`
	Operation string    `json:"operation"`
	CreatedAt time.Time `json:"created_at"`
}

// GetTable reports one tracked table's current row count and, for the two
// tables commit_log actually versions, the most recent entry recorded for
// it.
func (s *Server) GetTable(w http.ResponseWriter, r *http.Request) {
	name := chi.URLParam(r, "name")
	countQuery, ok := tableRowCountQueries[name]
	if !ok {
		s.writeError(w, http.StatusNotFound, fmt.Sprintf("unknown table %q", name), nil)
		return
	}

	ctx := r.Context()
	info := tableInfo{Table: name}
	if err := s.DB.QueryRowContext(ctx, countQuery).Scan(&info.RowCount); err != nil {
		s.writeError(w, http.StatusInternalServerError, "", err)
		return
	}

	if tablesWithCommitHistory[name] {
		entry, err := latestCommit(ctx, s.DB, name)
		if err != nil {
			s.writeError(w, http.StatusInternalServerError, "", err)
			return
		}
		info.LatestCommit = entry
	}

	s.writeJSON(w, http.StatusOK, info)
}

// latestCommit reads the highest-version_id commit_log row for table,
// or nil if that table has never had one recorded (a freshly migrated
// database with nothing ingested yet).
func latestCommit(ctx context.Context, db *sql.DB, table string) (*commitLogEntry, error) {
	var e commitLogEntry
	err := db.QueryRowContext(ctx, `
		SELECT version_id, operation, created_at
		FROM commit_log
		WHERE table_name = $1
		ORDER BY version_id DESC
		LIMIT 1
	`, table).Scan(&e.VersionID, &e.Operation, &e.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &e, nil
}
