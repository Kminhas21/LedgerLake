package api

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/go-chi/chi/v5"

	"miniedge/blockchain/internal/query"
)

// eventsLimit bounds the /events feed to the most recent handful of swaps.
// This route has no filters — it exists as a quick "is anything flowing"
// check, not a general query interface (that is what POST /query is for,
// with internal/query's own MaxRows enforcing a much larger, deliberate
// cap) — so a small, fixed limit is the right default rather than an
// unbounded SELECT.
const eventsLimit = 100

// ListEvents returns the most recent canonical swap events, newest first.
//
// status = 'canonical' is pinned the same way internal/query.Execute pins
// it: swap_events keeps orphaned rows around as reorg history (see
// store.MarkOrphaned's doc comment), but a feed of "what is happening on
// the pool" should show only the ledger's current answer, not a losing
// fork's abandoned trades mixed in.
func (s *Server) ListEvents(w http.ResponseWriter, r *http.Request) {
	rows, err := s.DB.QueryContext(r.Context(), `
		SELECT id, block_number, block_hash, log_index, tx_hash, pool_address,
		       amount0::text, amount1::text, sqrt_price_x96::text, tick, block_timestamp
		FROM swap_events
		WHERE status = 'canonical'
		ORDER BY block_number DESC, log_index DESC
		LIMIT $1
	`, eventsLimit)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "", err)
		return
	}
	defer rows.Close()
	s.writeRows(w, rows)
}

// ListEventsAsOf answers "what did the canonical chain look like, truncated
// at this block height?" via store.TableAsOfBlock — see that function's
// doc comment for exactly what question this is and, just as importantly,
// what it is not (it is not Delta Lake's VERSION AS OF; a row orphaned by
// a reorg since height N stays absent even when N <= the height it was
// orphaned at).
func (s *Server) ListEventsAsOf(w http.ResponseWriter, r *http.Request) {
	raw := chi.URLParam(r, "as_of_block")
	block, err := strconv.ParseUint(raw, 10, 63) // block_number is a BIGINT
	if err != nil {
		s.writeError(w, http.StatusBadRequest,
			"as_of_block must be an integer from 0 to 9223372036854775807, got "+strconv.Quote(raw), nil)
		return
	}

	snap, err := s.Store.TableAsOfBlock(r.Context(), "swap_events", block)
	if errors.Is(err, query.ErrTooManyRows) {
		s.writeError(w, http.StatusBadRequest, fmt.Sprintf(
			"more than %d rows at or below block %d; use POST /query with a block range, "+
				"e.g. WHERE block_number >= <from> AND block_number <= <to>",
			query.MaxRows, block), nil)
		return
	}
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "", err)
		return
	}
	s.writeJSON(w, http.StatusOK, snap)
}
