package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// Block mirrors one row of the blocks table: the minimal per-height chain
// history LedgerLake tracks to drive reorg / confidence-tier promotion
// (see migrations/002_confidence_tier.up.sql). This is a store-local type
// rather than a reuse of chain.Block — the store package must not import
// chain, so the caller (the ingestor's sink) converts a chain.Block into
// this at the boundary.
type Block struct {
	Number     uint64
	Hash       string
	ParentHash string
	Timestamp  time.Time
}

// SwapEvent is one append-only row in swap_events: a single decoded
// Uniswap V3 Swap log, plus its parent block's identity.
//
// BlockHash, ParentHash and BlockTimestamp are carried directly on this
// struct rather than looked up from the blocks table by block_number at
// insert time. That lookup is the wrong design here: blocks.block_number
// is the table's primary key, so during a reorg — where two different
// blocks can share the same block_number — the blocks row for a given
// height can be the *other* fork's block, or (if AppendBlock for this
// height hasn't run yet, or never will because the sink orders writes
// differently) no row at all. A correlated subquery keyed on block_number
// would then silently attach a wrong or NULL parent_hash/block_timestamp
// to an otherwise-correct swap row. Since the chain.Log/chain.Block the
// caller decoded already carries these values, passing them through on
// the struct makes AppendSwapEvent correct regardless of AppendBlock's
// ordering or of any in-flight reorg handling.
type SwapEvent struct {
	BlockNumber    uint64
	BlockHash      string
	ParentHash     string
	BlockTimestamp time.Time
	LogIndex       uint32
	TxHash         string
	Pool           string
	Sender         string
	Amount0        string // NUMERIC as string to preserve precision — never float.
	Amount1        string
	SqrtPX96       string
	Tick           int32
	Liquidity      string
}

// AppendBlock inserts a block header into the blocks table.
//
// ON CONFLICT (block_number) DO NOTHING makes this idempotent: the
// ingestor may see the same block twice (e.g. a gap-backfill re-fetching
// a height it already processed after a WebSocket reconnect), and this
// guards against a duplicate-key error on retry. It also means the first
// writer for a given height wins — blocks is keyed by height, not hash,
// so replacing a height's row when a reorg swaps in a different block at
// the same height is out of scope for this helper.
func AppendBlock(ctx context.Context, tx *sql.Tx, b *Block) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO blocks (block_number, block_hash, parent_hash, timestamp)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (block_number) DO NOTHING
	`, b.Number, b.Hash, b.ParentHash, b.Timestamp)
	if err != nil {
		return fmt.Errorf("store: append block: %w", err)
	}
	return nil
}

// AppendSwapEvent inserts one decoded Swap event log into swap_events.
// swap_events is append-only: after insert, a row is only ever touched
// again to promote its confidence tier or flip status to 'orphaned' on a
// reorg — never to change any of the values inserted here.
//
// The ON CONFLICT (block_hash, log_index) clause is what makes this call
// safe to retry: block_hash+log_index uniquely identifies a single log on
// a single block, so re-delivering the same log (e.g. the ingestor
// re-fetches a block during gap backfill after a reconnect) never errors
// and never duplicates the row.
//
// When the stored row is orphaned, the conflict does one thing more: it
// puts the row back to 'canonical'. Being re-delivered means the block
// named by block_hash is being ingested as part of the canonical chain
// again — and because a block hash belongs to exactly one block on exactly
// one fork, that is proof rather than inference. Chains do sometimes
// return to a fork they abandoned, and without this the winning chain's
// own data stays labelled as the loser's forever, with no later pass able
// to notice: the ledger would report a height whose blocks row says
// canonical and whose swap rows say orphaned. The values inserted here are
// still never rewritten — status is the mutable "which fork won" label,
// and this is orphaning's exact inverse.
//
// The restore carries the same `confidence <> 'finalized'` predicate every
// other write to swap_events.status carries (see MarkOrphaned). A finalized
// row is immutable, so it should never be orphaned in the first place and
// this branch should be unreachable — but "unreachable" is what the
// predicate is for. It is what makes the guarantee structural rather than
// dependent on every caller upstream being correct.
//
// It returns the two outcomes separately — inserted (a log stored for the
// first time) and restored (an orphaned row put back to canonical) —
// because they are different events and commit_log has to describe them
// differently. Lumping them together made a restore look like an append,
// so anything replaying commit_log to reconstruct appended-row counts
// double-counted that height. A re-delivery that changed nothing returns
// (0, 0): commit_log rows are permanent, so a version claiming a write that
// never happened would misdescribe the ledger forever.
func AppendSwapEvent(ctx context.Context, tx *sql.Tx, e *SwapEvent) (inserted, restored int, err error) {
	// xmax distinguishes the two branches of an upsert: Postgres leaves it
	// at 0 on a freshly inserted row and sets it on a row the statement
	// updated instead. It is the standard way to ask "did this INSERT
	// ... ON CONFLICT actually insert?", and the alternative — a separate
	// INSERT then UPDATE — would double the statements per log for the same
	// answer. When the DO UPDATE's WHERE excludes the row, nothing is
	// written and nothing is returned, which surfaces as sql.ErrNoRows.
	var wasInsert bool
	queryErr := tx.QueryRowContext(ctx, `
		INSERT INTO swap_events
		  (block_number, block_hash, parent_hash, log_index, tx_hash,
		   pool_address, sender, amount0, amount1, sqrt_price_x96, tick, liquidity,
		   block_timestamp)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8::numeric, $9::numeric, $10::numeric, $11, $12::numeric, $13)
		ON CONFLICT (block_hash, log_index) DO UPDATE
		  SET status = 'canonical'
		  WHERE swap_events.status = 'orphaned'
		    AND swap_events.confidence <> 'finalized'
		RETURNING (xmax = 0)
	`, e.BlockNumber, e.BlockHash, e.ParentHash, e.LogIndex, e.TxHash, e.Pool, e.Sender,
		e.Amount0, e.Amount1, e.SqrtPX96, e.Tick, e.Liquidity, e.BlockTimestamp).Scan(&wasInsert)
	if errors.Is(queryErr, sql.ErrNoRows) {
		return 0, 0, nil
	}
	if queryErr != nil {
		return 0, 0, fmt.Errorf("store: append swap event: %w", queryErr)
	}
	if wasInsert {
		return 1, 0, nil
	}
	return 0, 1, nil
}

// RecordCommit appends one row to commit_log describing a write operation
// and returns its new version_id. commit_log is LedgerLake's version
// history: rows are never modified after insert, so replaying them in
// version_id order reconstructs the exact sequence of writes made to a
// table over time.
//
// operation is one of:
//
//   - 'append'   — n rows stored that did not exist before
//   - 'rollback' — n rows taken out of canonical by a reorg, or by recovery
//     discarding what sat above the resume point
//   - 'restore'  — n rows that were already stored, put back to canonical
//     because the fork they belong to won again. Distinct from 'append'
//     because a replay that counted them as new would double-count rows the
//     ledger already held (migration 003).
//   - 'schema_change'
//
// The set is enforced by a CHECK constraint on the column, so a value
// outside it fails the whole transaction rather than being recorded.
func RecordCommit(ctx context.Context, tx *sql.Tx, table, operation string,
	blockRangeStart, blockRangeEnd *uint64, affectedRows int, parentVersionID *int64) (int64, error) {
	var id int64
	err := tx.QueryRowContext(ctx, `
		INSERT INTO commit_log
		  (table_name, operation, block_range_start, block_range_end,
		   affected_row_count, parent_version_id)
		VALUES ($1, $2, $3, $4, $5, $6)
		RETURNING version_id
	`, table, operation, blockRangeStart, blockRangeEnd, affectedRows, parentVersionID).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("store: record commit: %w", err)
	}
	return id, nil
}
