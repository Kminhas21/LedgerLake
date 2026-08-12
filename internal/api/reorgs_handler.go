package api

import "net/http"

// reorgsLimit bounds how many commit_log rows /reorgs returns, newest
// first. This is an observability feed, not an export tool — a human
// checking "has this pool been reorging a lot" needs recent history, not
// the whole table.
const reorgsLimit = 100

// ListReorgs reports every commit_log row whose operation is 'rollback' or
// 'restore', newest first.
//
// # This is not a reorg feed, and must not be read as one
//
// A reorg does produce these rows, but it is not the only thing that does.
// chain.Pipeline.Resume's crash-recovery discard — history above the
// contiguous resume point, which no longer has a verifiable provenance
// after a crash — also writes operation='rollback', with a block range and
// a row count, and nothing in the row distinguishes it from a rollback a
// real fork caused. That is a deliberate schema-level decision, not a gap:
// both events are "canonical rows stopped being canonical", which is
// exactly what a rollback version means, and inventing a fifth operation to
// separate them would make replaying the log harder for no gain to the
// invariant it exists to guarantee.
//
// The consequence has to be stated wherever the rows are served, because it
// is the trap a reader falls into on their first look at this endpoint:
// **counting rollback rows here does not count reorgs.** That is the same
// ruling internal/metrics records for ledgerlake_reorgs_detected_total,
// which is incremented from the pipeline's own once-only reorg
// notification precisely so it is not derived from this table. If the
// question is "how often has this deployment reorged", the metric answers
// it and this endpoint does not.
//
// What this endpoint is good for is the audit trail: every occasion on
// which committed rows were withdrawn ('rollback') or reinstated
// ('restore'), with the affected range, the row count, and the version's
// place in its table's lineage. 'append' and 'schema_change' are ordinary
// forward progress and are excluded, so a caller does not have to filter
// routine ingestion out of the answer themselves. store.RecordCommit's doc
// comment defines what each operation means.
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
