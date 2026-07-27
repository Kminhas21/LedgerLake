package store

import (
	"context"
	"database/sql"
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
// It returns how many rows actually changed — 1 for a new log or a
// restored one, 0 for a re-delivery that changed nothing. Callers need
// that distinction to keep commit_log honest: commit_log rows are
// permanent, so recording an 'append' version for a retry that wrote
// nothing would leave the ledger's history claiming a write that never
// happened.
func AppendSwapEvent(ctx context.Context, tx *sql.Tx, e *SwapEvent) (int, error) {
	res, err := tx.ExecContext(ctx, `
		INSERT INTO swap_events
		  (block_number, block_hash, parent_hash, log_index, tx_hash,
		   pool_address, sender, amount0, amount1, sqrt_price_x96, tick, liquidity,
		   block_timestamp)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8::numeric, $9::numeric, $10::numeric, $11, $12::numeric, $13)
		ON CONFLICT (block_hash, log_index) DO UPDATE
		  SET status = 'canonical'
		  WHERE swap_events.status = 'orphaned'
	`, e.BlockNumber, e.BlockHash, e.ParentHash, e.LogIndex, e.TxHash, e.Pool, e.Sender,
		e.Amount0, e.Amount1, e.SqrtPX96, e.Tick, e.Liquidity, e.BlockTimestamp)
	if err != nil {
		return 0, fmt.Errorf("store: append swap event: %w", err)
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("store: append swap event: rows affected: %w", err)
	}
	return int(rows), nil
}

// RecordCommit appends one row to commit_log describing a write operation
// (an append, rollback, or schema_change) and returns its new version_id.
// commit_log is LedgerLake's version history: rows are never modified
// after insert, so replaying them in version_id order reconstructs the
// exact sequence of writes made to a table over time.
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
