package store

import (
	"context"
	"database/sql"
	"errors"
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

	// SafeAnchored and FinalizedAnchored report whether that tier's Anchor is
	// the block stored at its height. False means the tier promoted nothing.
	SafeAnchored      bool
	FinalizedAnchored bool

	// StoppedAbove is the height promotion could not pass although blocks
	// below it still await finalization, because no stored block there has the
	// hash its parent_hash names. 0 when nothing was left behind.
	StoppedAbove uint64
}

// Anchor names one block on the node's chain. A height alone cannot stand for
// it: after a reorg the store may hold a different block at that height.
type Anchor struct {
	Number uint64
	Hash   string
}

// ErrAnchorMoved is returned by PromoteConfidence when a reorg removed an
// anchor while the pass was running. The transaction must be rolled back; the
// next pass starts from the new history.
var ErrAnchorMoved = errors.New("store: promotion anchor is no longer stored")

// PromotionTop returns the highest height promotion may reach: the end of the
// run of blocks with no hole that starts at the highest finalized one, or at the
// lowest block while none is finalized. An empty blocks table returns 0.
//
// It answers ResumePoint's question at a cost that does not grow with history,
// because a promoter asks it every minute. Skipping the finalized blocks is safe:
// MarkOrphaned never deletes one, so no new hole can open among them.
func PromotionTop(ctx context.Context, tx *sql.Tx) (uint64, error) {
	var n uint64
	err := tx.QueryRowContext(ctx, `
		SELECT block_number
		FROM (
			SELECT block_number, lead(block_number) OVER (ORDER BY block_number) AS next
			FROM blocks
			WHERE block_number >= COALESCE(
				(SELECT block_number FROM blocks WHERE confidence = 'finalized' ORDER BY block_number DESC LIMIT 1),
				(SELECT min(block_number) FROM blocks))
		) AS tail
		WHERE next IS DISTINCT FROM block_number + 1
		ORDER BY block_number
		LIMIT 1
	`).Scan(&n)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("store: promotion top: %w", err)
	}
	return n, nil
}

// PromoteConfidence advances confidence tiers on both blocks and
// swap_events, in the given transaction, so the two tables can never
// disagree about a height's confidence. safe and finalized are blocks the
// connected node has on its chain at or below its own "safe" and "finalized"
// tags (see chain.ConfidencePromoter) — this function trusts whatever it is
// handed and does no RPC of its own.
//
// # Only blocks proven to be on the node's chain
//
// The stored block at an anchor's height must have the anchor's hash;
// otherwise the store holds a losing fork there and the tier promotes nothing.
// Below the anchor, promotion reaches only as far as the parent hashes link,
// because a matching hash proves its ancestors and nothing else. The match is
// repeated as a predicate on every UPDATE and once more, under a row lock, at
// the end: each statement sees its own snapshot under READ COMMITTED, so a
// reorg committing between two of them could otherwise leave the two tables
// promoted to different heights.
//
// # Tier boundary
//
// A row at or below the finalized anchor is 'finalized'. A row above that but
// at or below the safe anchor is 'safe'. A row above that stays 'unsafe'.
// Both anchors are inclusive of the boundary height itself: the node
// naming block N as its finalized tag is asserting N itself will not
// reorg, so N is finalized, not merely safe.
//
// # Monotonic — never demotes
//
// Every UPDATE below only ever raises a row's tier, and each one excludes
// rows already at or above the tier it would set (`confidence <>
// 'finalized'` on the finalized UPDATE, `confidence NOT IN ('safe',
// 'finalized')` on the safe one). That is what makes a pass safe to run
// with an anchor *lower* than an earlier pass saw — a node briefly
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
// swap_events additionally requires the row to belong to the block stored at its
// height, and status = 'canonical'. An orphaned row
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
// # No validation that finalized is at or below safe
//
// A node should never report its finalized tag ahead of its safe tag, but
// if one briefly did, both UPDATEs above still produce a correct — if
// momentarily redundant — result: rows up to the finalized anchor go straight
// to 'finalized' regardless of order, and the safe UPDATE's own guard
// excludes anything the finalized UPDATE already claimed. There is no
// height range for which running both in the order below is unsafe, so no
// separate check is added purely to reject that ordering.
func PromoteConfidence(ctx context.Context, tx *sql.Tx, safe, finalized Anchor) (PromotionResult, error) {
	var r PromotionResult

	finalizedFrom, ok, stuck, err := linkedFrom(ctx, tx, finalized)
	if err != nil {
		return r, err
	}
	r.FinalizedAnchored = ok
	if stuck {
		r.StoppedAbove = finalizedFrom
	}
	safeFrom, ok, stuck, err := linkedFrom(ctx, tx, safe)
	if err != nil {
		return r, err
	}
	r.SafeAnchored = ok
	if stuck {
		r.StoppedAbove = safeFrom
	}

	// The range on b keeps this from reading all of blocks.
	const ofStoredBlock = ` AND EXISTS (SELECT 1 FROM blocks b WHERE b.block_number BETWEEN $1 AND $2
		AND b.block_number = swap_events.block_number AND b.block_hash = swap_events.block_hash)`
	const anchored = ` AND EXISTS (SELECT 1 FROM blocks a WHERE a.block_number = $2 AND a.block_hash = $3)`
	for _, u := range []struct {
		name     string
		anchored bool
		from     uint64
		anchor   Anchor
		promoted *int64
		query    string
	}{
		{"swap_events -> finalized", r.FinalizedAnchored, finalizedFrom, finalized, &r.SwapEventsPromotedToFinalized, `
			UPDATE swap_events
			SET confidence = 'finalized'
			WHERE block_number BETWEEN $1 AND $2
			  AND status = 'canonical'
			  AND confidence <> 'finalized'` + ofStoredBlock},
		{"swap_events -> safe", r.SafeAnchored, safeFrom, safe, &r.SwapEventsPromotedToSafe, `
			UPDATE swap_events
			SET confidence = 'safe'
			WHERE block_number BETWEEN $1 AND $2
			  AND status = 'canonical'
			  AND confidence NOT IN ('safe', 'finalized')` + ofStoredBlock},
		{"blocks -> finalized", r.FinalizedAnchored, finalizedFrom, finalized, &r.BlocksPromotedToFinalized, `
			UPDATE blocks
			SET confidence = 'finalized'
			WHERE block_number BETWEEN $1 AND $2
			  AND confidence <> 'finalized'`},
		{"blocks -> safe", r.SafeAnchored, safeFrom, safe, &r.BlocksPromotedToSafe, `
			UPDATE blocks
			SET confidence = 'safe'
			WHERE block_number BETWEEN $1 AND $2
			  AND confidence NOT IN ('safe', 'finalized')`},
	} {
		if !u.anchored {
			continue
		}
		res, err := tx.ExecContext(ctx, u.query+anchored, u.from, u.anchor.Number, u.anchor.Hash)
		if err != nil {
			return r, fmt.Errorf("store: promote confidence: %s: %w", u.name, err)
		}
		if *u.promoted, err = res.RowsAffected(); err != nil {
			return r, fmt.Errorf("store: promote confidence: %s rows affected: %w", u.name, err)
		}
	}

	if r.FinalizedAnchored {
		if err := lockAnchor(ctx, tx, finalized); err != nil {
			return r, err
		}
	}
	if r.SafeAnchored {
		if err := lockAnchor(ctx, tx, safe); err != nil {
			return r, err
		}
	}
	return r, nil
}

// linkedFrom returns the lowest height connected to a by parent hashes, walking
// down no further than the first finalized block: an earlier pass already took
// everything that links below it. Stopping there also keeps the walk short if a
// link is ever broken for good. ok is false when a is not the block stored at its
// height; stuck reports that blocks below from still await finalization.
func linkedFrom(ctx context.Context, tx *sql.Tx, a Anchor) (from uint64, ok, stuck bool, err error) {
	var low sql.NullInt64
	err = tx.QueryRowContext(ctx, `
		WITH RECURSIVE walk AS (
			SELECT block_number, parent_hash, confidence
			FROM blocks
			WHERE block_number = $1 AND block_hash = $2
		  UNION ALL
			SELECT b.block_number, b.parent_hash, b.confidence
			FROM blocks b
			JOIN walk ON b.block_number = walk.block_number - 1
			         AND b.block_hash = walk.parent_hash
			WHERE walk.confidence <> 'finalized'
		)
		SELECT min(block_number),
		       COALESCE(min(block_number) > (SELECT min(block_number) FROM blocks WHERE confidence <> 'finalized'), false)
		FROM walk
	`, a.Number, a.Hash).Scan(&low, &stuck)
	if err != nil {
		return 0, false, false, fmt.Errorf("store: promote confidence: walk down from block %d: %w", a.Number, err)
	}
	return uint64(low.Int64), low.Valid, stuck, nil
}

// lockAnchor confirms a is still stored and keeps it so until tx ends.
func lockAnchor(ctx context.Context, tx *sql.Tx, a Anchor) error {
	var one int
	err := tx.QueryRowContext(ctx,
		"SELECT 1 FROM blocks WHERE block_number = $1 AND block_hash = $2 FOR SHARE", a.Number, a.Hash).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: block %d %s", ErrAnchorMoved, a.Number, a.Hash)
	}
	if err != nil {
		return fmt.Errorf("store: promote confidence: re-check block %d: %w", a.Number, err)
	}
	return nil
}
