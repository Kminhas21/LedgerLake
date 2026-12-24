package store

import (
	"context"
	"fmt"

	"miniedge/blockchain/internal/query"
)

// TableAsOfBlock answers "what does the canonical chain look like, right
// now, truncated at block height N?" — not "what did the table look like
// at the moment N was the tip." Those are two different questions, and the
// difference matters enough that it needs to be said plainly rather than
// left for a reader to assume from the name.
//
// A true point-in-time query (Delta Lake's VERSION AS OF, or a database's
// AS OF SYSTEM TIME) replays history back to how it looked at some past
// moment, including facts that were true then and have since been revised.
// This function does not do that. If a row was canonical at height N when
// N was the tip, but a reorg has since orphaned it, TableAsOfBlock(ctx,
// "swap_events", N) will *not* show it — because it reads swap_events.status
// as it stands today, and today the chain says that row lost. What this
// function actually answers is: "of everything the chain currently
// considers real, here is the slice at or below height N." That is a
// useful and honest question — it is just not the same one Delta Lake's
// AS OF answers, and this project must not claim otherwise.
//
// This is also why the query reads swap_events.status directly instead of
// replaying commit_log to derive it (the brief for this function originally
// described a commit_log walk — that approach turned out to be impossible
// given the schema commit_log actually has, not merely undesirable). A
// commit_log row records a block range and a row count — "rollback
// [103,105], 3 rows" — but never which rows. With more than one candidate
// block at some height in that range (exactly what a reorg produces),
// replaying the log cannot tell you which of the competing rows the 3
// belonged to, or how a count splits across heights. status is the only
// place that per-row fact is actually recorded, so it is the only place a
// correct answer can come from.
//
// More than query.MaxRows matching rows is query.ErrTooManyRows, never a
// truncated result.
func (s *Store) TableAsOfBlock(ctx context.Context, table string, block uint64) ([]map[string]interface{}, error) {
	if table != "swap_events" {
		return nil, fmt.Errorf("store: time travel not supported for table %q", table)
	}
	rows, err := s.DB.QueryContext(ctx, `
		SELECT id, block_number, block_hash, log_index, tx_hash, pool_address,
		       sender, amount0::text, amount1::text, sqrt_price_x96::text,
		       tick, liquidity::text, block_timestamp
		FROM swap_events
		WHERE status = 'canonical' AND block_number <= $1
		ORDER BY block_number, log_index
		LIMIT $2
	`, block, query.MaxRows+1)
	if err != nil {
		return nil, fmt.Errorf("store: as-of block %d: %w", block, err)
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return nil, fmt.Errorf("store: as-of block %d: columns: %w", block, err)
	}

	out := []map[string]interface{}{}
	for rows.Next() {
		vals := make([]interface{}, len(cols))
		ptrs := make([]interface{}, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, fmt.Errorf("store: as-of block %d: scan: %w", block, err)
		}
		m := make(map[string]interface{}, len(cols))
		for i, c := range cols {
			m[c] = vals[i]
		}
		out = append(out, m)
		if len(out) > query.MaxRows {
			return nil, fmt.Errorf("store: as-of block %d: %w", block, query.ErrTooManyRows)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: as-of block %d: %w", block, err)
	}
	return out, nil
}
