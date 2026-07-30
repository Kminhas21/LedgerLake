package api

import "net/http"

// reorgsLimit bounds how many commit_log rows /reorgs returns, newest
// first. This is an observability feed, not an export tool — a human
// checking "has this pool been reorging a lot" needs recent history, not
// the whole table.
const reorgsLimit = 100

// ListReorgs reports the commit_log rows a chain reorganization produces.
//
// store.RecordCommit's doc comment defines what each operation means; the
// two that matter here are 'rollback' (canonical rows taken out because
// their fork lost — written by store.MarkOrphaned's caller) and 'restore'
// (rows put back because the chain returned to that fork — written by
// store.AppendSwapEvent's caller when a re-delivered log matches an
// orphaned row). 'append' and 'schema_change' are ordinary forward
// progress, not a reorg, so they are excluded — a caller asking "what has
// reorged" should not have to filter routine ingestion out of the answer
// themselves.
func (s *Server) ListReorgs(w http.ResponseWriter, r *http.Request) {
	rows, err := s.DB.QueryContext(r.Context(), `
		SELECT version_id, table_name, operation, block_range_start, block_range_end,
		       affected_row_count, parent_version_id, created_at
		FROM commit_log
		WHERE operation IN ('rollback', 'restore')
		ORDER BY version_id DESC
		LIMIT $1
	`, reorgsLimit)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "", err)
		return
	}
	defer rows.Close()
	s.writeRows(w, rows)
}
