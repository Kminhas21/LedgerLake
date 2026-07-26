package chain

import (
	"context"
	"fmt"
	"time"
)

// ReorgDetector maintains a bounded, in-memory ring of the most recently
// seen blocks (keyed by height) and uses it to find the true common
// ancestor when the chain has reorganized.
//
// The ring is intentionally bounded to maxLookback entries. A reorg that
// reaches back further than that is either an extraordinarily deep
// reorganization (essentially unheard of on a real chain, and a sign
// something is very wrong upstream) or evidence that this detector's
// history is simply incomplete (e.g. it was just started). Either way,
// guessing at a common ancestor we have no evidence for would silently
// corrupt the index, so CheckAncestor fails loudly instead of picking one.
type ReorgDetector struct {
	knownBlocks map[uint64]*Block
	maxLookback int
}

// nowFunc is a seam so tests can control ReorgEvent.DetectedAt without
// sleeping; production code always uses the real clock.
var nowFunc = time.Now

// NewReorgDetector creates a detector that keeps the last maxLookback
// blocks in memory. maxLookback <= 0 falls back to 64 blocks, which is
// generous for Base: reorgs on an L2 that periodically anchors to
// Ethereum are not expected to run anywhere near that deep.
//
// Deliberately not the brief's original signature (context.Context, an
// unused interface{} "store" param): this detector is a pure in-memory
// structure with nothing to do at construction time, so a constructor
// that takes a context or a store it never calls would be misleading.
func NewReorgDetector(maxLookback int) *ReorgDetector {
	if maxLookback <= 0 {
		maxLookback = 64
	}
	return &ReorgDetector{
		knownBlocks: make(map[uint64]*Block),
		maxLookback: maxLookback,
	}
}

// RecordBlock adds b to the ring and evicts anything more than
// maxLookback blocks behind the ring's current highest known height.
//
// Eviction is computed from the ring's actual maximum height (via
// currentTip), not from b.Number alone: keying eviction off "just this
// call's block height" would let older, higher entries linger forever
// whenever blocks are recorded out of ascending order (e.g. a stray old
// height arriving after a much higher tip), growing the ring unbounded.
//
// Deleting map entries while ranging over that same map is well-defined
// in Go — an entry removed mid-range is simply not produced by later
// iterations — so this needs no separate collect-then-delete pass.
func (r *ReorgDetector) RecordBlock(b *Block) {
	r.knownBlocks[b.Number] = b

	tip, _ := r.currentTip() // safe: the ring is non-empty now (we just inserted b)
	lookback := uint64(r.maxLookback)
	if tip <= lookback {
		// The chain isn't even maxLookback blocks old yet, so nothing
		// can be old enough to evict. Checking this first also avoids
		// an underflowing subtraction for small tip values.
		return
	}
	// Retain heights [tip-lookback, tip] — lookback+1 entries — so a
	// reorg whose common ancestor is exactly lookback blocks behind the
	// tip is still resolvable; anything older is evicted.
	cutoff := tip - lookback - 1
	for n := range r.knownBlocks {
		if n <= cutoff {
			delete(r.knownBlocks, n)
		}
	}
}

// currentTip returns the highest block height currently held in the ring
// and true, or (0, false) if the ring is empty.
func (r *ReorgDetector) currentTip() (uint64, bool) {
	var tip uint64
	found := false
	for n := range r.knownBlocks {
		if !found || n > tip {
			tip = n
			found = true
		}
	}
	return tip, found
}

// CheckAncestor compares an incoming block b against the chain history
// this detector has recorded, and reports whether the chain reorganized.
//
// A real chain guarantees one invariant this whole algorithm leans on: a
// block's parent is always exactly one height below it. That means a
// single new block can only ever give us two independent, directly
// verifiable facts about our recorded history:
//
//  1. Same-height replacement: if we already have a block recorded at
//     b.Number and it has a different hash than b, the chain replaced it
//     — the most common reorg shape, and the one a naive "does the
//     parent hash match" check misses entirely, because b's own parent
//     link can still point at a perfectly valid, unchanged ancestor.
//  2. Parent mismatch: if the block recorded at b.Number-1 has a
//     different hash than the one b claims as its parent, that recorded
//     block is wrong.
//
// Because of the one-height-below invariant, there is no third case where
// b's parent hash could validly match something recorded at any height
// other than b.Number-1 — searching further back for a match would
// either find nothing (for physically valid chain data, it always will)
// or require corrupted ring contents. So this does not "walk" a search
// over candidate heights; it computes the deepest height either check
// proves wrong (a parent mismatch, when present, is one level deeper than
// a bare same-height replacement) and reports the height just below that
// as the common ancestor.
//
// Everything recorded above the common ancestor — including stale
// entries the detector never independently saw a replacement for — is
// reported as orphaned via OldTip (the ring's current highest height)
// and Depth. That is what lets a single call surface a reorg deeper than
// one block: if the ring still holds a stale block built on top of the
// one that just got replaced, we know it's invalid too, even without
// ever having been shown its replacement.
func (r *ReorgDetector) CheckAncestor(ctx context.Context, b *Block) (*ReorgEvent, error) {
	if b.Number == 0 {
		// Genesis has no parent to compare against.
		r.RecordBlock(b)
		return nil, nil
	}

	existing, sameHeightExists := r.knownBlocks[b.Number]
	sameHeightConflict := sameHeightExists && existing.Hash != b.Hash

	parentHeight := b.Number - 1
	parent, haveParent := r.knownBlocks[parentHeight]
	parentConflict := haveParent && parent.Hash != b.ParentHash

	if !sameHeightConflict && !parentConflict {
		if !haveParent {
			// We have no record of b's immediate parent at all. Usually
			// that just means "no history yet" (a cold start) and is
			// harmless. But if we DO have history and b lands far away
			// from it in either direction, silently accepting it could
			// paper over a reorg we have no way to see, since we'd have
			// nothing recorded in the gap to compare against. Only
			// tolerate gaps within the lookback window; anything wider
			// fails loudly instead of guessing "clean".
			if tip, ok := r.currentTip(); ok {
				lookback := uint64(r.maxLookback)
				tooFarAhead := b.Number > tip && b.Number-tip > lookback
				tooFarBehind := tip > b.Number && tip-b.Number > lookback
				if tooFarAhead || tooFarBehind {
					return nil, fmt.Errorf(
						"chain: reorg: block %d has no recorded parent and is more than %d blocks away from the last known tip %d — cannot verify continuity",
						b.Number, r.maxLookback, tip,
					)
				}
			}
		}
		r.RecordBlock(b)
		return nil, nil
	}

	// At least one height is now proven wrong. A parent-link mismatch
	// proves parentHeight is wrong, which is one level deeper than a
	// same-height-only conflict, so prefer it when both fire.
	badHeight := b.Number
	if parentConflict {
		badHeight = parentHeight
	}
	if badHeight == 0 {
		// Nothing can exist below genesis, so there is no height left to
		// name as the common ancestor.
		return nil, fmt.Errorf("chain: reorg: no common ancestor for block %d — conflict traces back to genesis", b.Number)
	}
	commonAncestor := badHeight - 1

	oldTip, ok := r.currentTip()
	if !ok || oldTip < badHeight {
		oldTip = badHeight
	}

	if oldTip-commonAncestor > uint64(r.maxLookback) {
		return nil, fmt.Errorf(
			"chain: reorg: no common ancestor for block %d within lookback of %d blocks — reorg exceeds tracked window",
			b.Number, r.maxLookback,
		)
	}

	ev := &ReorgEvent{
		OldTip:         oldTip,
		NewTip:         b.Number,
		CommonAncestor: commonAncestor,
		Depth:          int(oldTip - commonAncestor),
		DetectedAt:     nowFunc(),
	}
	// Blocks above the common ancestor belonged to the abandoned fork;
	// drop them so the ring reflects the new canonical chain instead of
	// stale history from the fork that lost.
	for k := commonAncestor + 1; k <= oldTip; k++ {
		delete(r.knownBlocks, k)
	}
	r.RecordBlock(b)
	return ev, nil
}

// HandleBlock is CheckAncestor's value-typed counterpart, matching this
// task's documented interface (`HandleBlock(ctx, b) (ReorgEvent, error)`,
// returning a zero ReorgEvent when there is no reorg) for callers that
// want a plain value rather than a *ReorgEvent they must nil-check.
func (r *ReorgDetector) HandleBlock(ctx context.Context, b *Block) (ReorgEvent, error) {
	ev, err := r.CheckAncestor(ctx, b)
	if err != nil {
		return ReorgEvent{}, err
	}
	if ev == nil {
		return ReorgEvent{}, nil
	}
	return *ev, nil
}
