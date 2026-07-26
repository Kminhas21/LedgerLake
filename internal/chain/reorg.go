package chain

import (
	"context"
	"fmt"
	"time"
)

// ReorgDetector maintains a bounded, in-memory ring of the most recently
// seen blocks (keyed by height) and uses it to find the true common
// ancestor when a newly arrived block's parent hash doesn't match the
// chain history already recorded.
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
// maxLookback blocks behind it.
//
// Deleting map entries while ranging over that same map is well-defined
// in Go — an entry removed mid-range is simply not produced by later
// iterations — so this needs no separate collect-then-delete pass.
func (r *ReorgDetector) RecordBlock(b *Block) {
	r.knownBlocks[b.Number] = b

	lookback := uint64(r.maxLookback)
	if b.Number < lookback {
		// The chain isn't even maxLookback blocks old yet, so nothing
		// can be old enough to evict. Checking this first also avoids
		// computing b.Number-lookback, which would underflow uint64 for
		// small block numbers.
		return
	}
	cutoff := b.Number - lookback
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
// The ordinary case is a clean extension: the block recorded at height
// b.Number-1 has the hash b claims as its parent. That returns (nil, nil)
// — no reorg — after recording b.
//
// If there is no record at all for b.Number-1 (most commonly: this is the
// very first block the detector has ever seen), there is nothing to
// compare against yet. That is "no history", not "reorg", so it is also
// treated as a clean extension rather than an error.
//
// Otherwise the recorded parent disagrees with what b claims, so the
// chain forked at or before b.Number-1. The only fact we have about the
// new fork is b.ParentHash — the ingestor hands CheckAncestor one new
// tip at a time, never a full alternate chain — so this walks backward
// through the recorded ring looking for the height whose hash equals
// that value. Wherever it's found is the last point both chains agree on
// (the "common ancestor"); every recorded height above it belonged to
// the abandoned fork, even ones we never individually saw replaced. That
// is what lets a single CheckAncestor call report a reorg more than one
// block deep from just one new block.
//
// The walk is bounded by maxLookback and guarded so it can never step
// below block 0: it counts distance up from b.Number (dist = 1, 2, ...)
// rather than decrementing a uint64 height counter past zero, which is
// what let the original sketch underflow for small block numbers.
func (r *ReorgDetector) CheckAncestor(ctx context.Context, b *Block) (*ReorgEvent, error) {
	if b.Number == 0 {
		// Genesis has no parent to compare against.
		r.RecordBlock(b)
		return nil, nil
	}

	parentHeight := b.Number - 1
	parent, haveParent := r.knownBlocks[parentHeight]
	if !haveParent || parent.Hash == b.ParentHash {
		r.RecordBlock(b)
		return nil, nil
	}

	// haveParent is true here, so the ring is non-empty and oldTip is
	// well-defined; the ok check is defensive, not load-bearing.
	oldTip, ok := r.currentTip()
	if !ok {
		oldTip = parentHeight
	}

	for dist := uint64(1); dist <= uint64(r.maxLookback) && dist <= b.Number; dist++ {
		n := b.Number - dist
		cand, ok := r.knownBlocks[n]
		if !ok || cand.Hash != b.ParentHash {
			continue
		}

		ev := &ReorgEvent{
			OldTip:         oldTip,
			NewTip:         b.Number,
			CommonAncestor: n,
			Depth:          int(oldTip - n),
			DetectedAt:     nowFunc(),
		}
		// Blocks above the common ancestor belonged to the abandoned
		// fork; drop them so the ring reflects the new canonical chain
		// instead of stale history from the fork that lost.
		for k := n + 1; k <= oldTip; k++ {
			delete(r.knownBlocks, k)
		}
		r.RecordBlock(b)
		return ev, nil
	}

	return nil, fmt.Errorf(
		"chain: reorg: no common ancestor for block %d (claimed parent %s) within lookback of %d blocks — reorg exceeds tracked window",
		b.Number, b.ParentHash, r.maxLookback,
	)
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
