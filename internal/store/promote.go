package store

import (
	"context"
	"database/sql"
	"fmt"
)

// PromotionResult reports how many rows one PromoteConfidence call moved
// into each tier, split by table and by destination tier. It exists so a
// caller (chain.ConfidencePromoter) can log something more useful than
// "it ran" — the counts are the only visible evidence that a promotion
// pass actually looked at real data, rather than the watermarks it was
// given happening to name nothing new.
type PromotionResult struct {
	BlocksPromotedToSafe          int64
	BlocksPromotedToFinalized     int64
	SwapEventsPromotedToSafe      int64
	SwapEventsPromotedToFinalized int64
}

// PromoteConfidence advances confidence tiers on both blocks and
// swap_events, in the given transaction, so the two tables can never
// disagree about a height's confidence. safeHeight and finalizedHeight
// come from the connected node's own "safe" and "finalized"
// eth_getBlockByNumber tags (see chain.Client.BlockByTag and
// chain.ConfidencePromoter) — this function trusts whatever it is handed
// and does no RPC of its own.
//
// # Tier boundary
//
// A row at or below finalizedHeight is 'finalized'. A row above that but
// at or below safeHeight is 'safe'. A row above safeHeight stays 'unsafe'.
// Both watermarks are inclusive of the boundary height itself: the node
// naming block N as its finalized tag is asserting N itself will not
// reorg, so N is finalized, not merely safe.
//
// # Monotonic — never demotes
//
// Every UPDATE below only ever raises a row's tier, and each one excludes
// rows already at or above the tier it would set (`confidence <>
// 'finalized'` on the finalized UPDATE, `confidence NOT IN ('safe',
// 'finalized')` on the safe one). That is what makes a pass safe to run
// with a watermark *lower* than an earlier pass saw — a node briefly
// reporting a stale tag (an RPC failover landing on a lagging replica, for
// instance) can only ever no-op against data already promoted past it,
// never pull it back down.
//
// The finalized UPDATE runs first specifically so a row promoted straight
// to 'finalized' *within this same pass* — skipping an explicit 'safe'
// write, which happens whenever the gap between the two tags is smaller
// than one polling interval, an entirely ordinary case — is excluded from
// the safe UPDATE that follows. Without both the ordering and the
// exclusion, the safe UPDATE would demote that row right back down inside
// the same transaction it was just promoted in.
//
// # Lock order
//
// swap_events is updated before blocks, the order MarkOrphaned uses. The two
// run concurrently over the same heights, so opposite orders would deadlock.
//
// # Only canonical rows
//
// swap_events additionally requires status = 'canonical'. An orphaned row
// lost its fork; finalizing it would make it permanently immune to the
// cleanup its own status already marks it eligible for, which is exactly
// the outcome the finalized-immutability guards elsewhere in this package
// (MarkOrphaned, AppendSwapEvent) exist to prevent for canonical data — it
// must not be created here by a different path.
//
// blocks carries no status column at all: MarkOrphaned deletes an
// orphaned height's blocks row outright rather than relabelling it (see
// AppendBlock's doc comment in swap_events.go), so every row remaining in
// blocks is canonical by construction and needs no equivalent filter.
//
// # No validation that finalizedHeight <= safeHeight
//
// A node should never report its finalized tag ahead of its safe tag, but
// if one briefly did, both UPDATEs above still produce a correct — if
// momentarily redundant — result: rows up to finalizedHeight go straight
// to 'finalized' regardless of order, and the safe UPDATE's own guard
// excludes anything the finalized UPDATE already claimed. There is no
// height range for which running both in the order below is unsafe, so no
// separate check is added purely to reject that ordering.
func PromoteConfidence(ctx context.Context, tx *sql.Tx, safeHeight, finalizedHeight uint64) (PromotionResult, error) {
	var r PromotionResult

	res, err := tx.ExecContext(ctx, `
		UPDATE swap_events
		SET confidence = 'finalized'
		WHERE block_number <= $1
		  AND status = 'canonical'
		  AND confidence <> 'finalized'
	`, finalizedHeight)
	if err != nil {
		return r, fmt.Errorf("store: promote confidence: swap_events -> finalized: %w", err)
	}
	if r.SwapEventsPromotedToFinalized, err = res.RowsAffected(); err != nil {
		return r, fmt.Errorf("store: promote confidence: swap_events -> finalized rows affected: %w", err)
	}

	res, err = tx.ExecContext(ctx, `
		UPDATE swap_events
		SET confidence = 'safe'
		WHERE block_number <= $1
		  AND status = 'canonical'
		  AND confidence NOT IN ('safe', 'finalized')
	`, safeHeight)
	if err != nil {
		return r, fmt.Errorf("store: promote confidence: swap_events -> safe: %w", err)
	}
	if r.SwapEventsPromotedToSafe, err = res.RowsAffected(); err != nil {
		return r, fmt.Errorf("store: promote confidence: swap_events -> safe rows affected: %w", err)
	}

	res, err = tx.ExecContext(ctx, `
		UPDATE blocks
		SET confidence = 'finalized'
		WHERE block_number <= $1
		  AND confidence <> 'finalized'
	`, finalizedHeight)
	if err != nil {
		return r, fmt.Errorf("store: promote confidence: blocks -> finalized: %w", err)
	}
	if r.BlocksPromotedToFinalized, err = res.RowsAffected(); err != nil {
		return r, fmt.Errorf("store: promote confidence: blocks -> finalized rows affected: %w", err)
	}

	res, err = tx.ExecContext(ctx, `
		UPDATE blocks
		SET confidence = 'safe'
		WHERE block_number <= $1
		  AND confidence NOT IN ('safe', 'finalized')
	`, safeHeight)
	if err != nil {
		return r, fmt.Errorf("store: promote confidence: blocks -> safe: %w", err)
	}
	if r.BlocksPromotedToSafe, err = res.RowsAffected(); err != nil {
		return r, fmt.Errorf("store: promote confidence: blocks -> safe rows affected: %w", err)
	}

	return r, nil
}
