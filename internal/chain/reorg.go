package chain

import (
	"context"
	"fmt"
	"time"
)

// BlockFetcher is the minimal capability ReorgDetector needs beyond its
// own in-memory ring: the ability to ask the chain directly for the
// block at a given height.
//
// A single incoming block only ever tells the detector about its own
// immediate parent (one hash, one height). Verifying a common ancestor
// more than one level back — the normal shape of a multi-block reorg
// delivered as a bare new tip, with no intermediate blocks ever shown to
// the detector — requires fetching the new fork's actual blocks and
// comparing hashes against recorded history, not computing an answer by
// subtraction. *Client already has a BlockByNumber method with this
// exact shape, so it satisfies this interface unchanged.
type BlockFetcher interface {
	BlockByNumber(ctx context.Context, n uint64) (*Block, error)
}

var _ BlockFetcher = (*Client)(nil)

// ReorgDetector maintains a bounded, in-memory ring of the most recently
// seen blocks (keyed by height) and uses it, together with a BlockFetcher,
// to find the true, verified common ancestor when the chain has
// reorganized.
//
// The ring is intentionally bounded to maxLookback entries, and the walk
// back through fetched blocks (see CheckAncestor) is bounded the same
// way. A reorg that reaches back further than that is either an
// extraordinarily deep reorganization (essentially unheard of on a real
// chain, and a sign something is very wrong upstream) or evidence that
// this detector's history is simply incomplete (e.g. it was just
// started). Either way, guessing at a common ancestor we have not
// verified would silently corrupt the index, so CheckAncestor fails
// loudly instead of picking one.
type ReorgDetector struct {
	knownBlocks map[uint64]*Block
	maxLookback int
	fetcher     BlockFetcher
}

// nowFunc is a seam so tests can control ReorgEvent.DetectedAt without
// sleeping; production code always uses the real clock.
var nowFunc = time.Now

// NewReorgDetector creates a detector that keeps the last maxLookback
// blocks in memory and uses fetcher to verify a common ancestor when the
// ring alone isn't enough. maxLookback <= 0 falls back to 64 blocks,
// which is generous for Base: reorgs on an L2 that periodically anchors
// to Ethereum are not expected to run anywhere near that deep.
//
// Deliberately not the brief's original signature (context.Context, an
// unused interface{} "store" param): this detector is a pure in-memory
// structure with nothing to do at construction time beyond holding onto
// fetcher, so a constructor that takes a context it never uses would be
// misleading.
func NewReorgDetector(fetcher BlockFetcher, maxLookback int) *ReorgDetector {
	if maxLookback <= 0 {
		maxLookback = 64
	}
	return &ReorgDetector{
		knownBlocks: make(map[uint64]*Block),
		maxLookback: maxLookback,
		fetcher:     fetcher,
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
// It first looks for one of two directly observable conflicts:
//
//  1. Same-height replacement: we already have a block recorded at
//     b.Number and it has a different hash than b — the most common
//     reorg shape, and the one a naive "does the parent hash match"
//     check misses entirely, because b's own parent link can still point
//     at a perfectly valid, unchanged ancestor.
//  2. Parent mismatch: the block recorded at b.Number-1 has a different
//     hash than the one b claims as its parent.
//
// Neither of those, by itself, says how deep the reorg goes. A single
// block only carries one fact about the new fork — its own parent's
// hash — so we cannot compute a deeper common ancestor by arithmetic;
// doing that would be asserting a value we never verified. Instead,
// findCommonAncestor walks backward, fetching the new fork's actual
// block at each candidate height (via BlockFetcher) and comparing its
// hash against what's recorded in the ring, until one matches. That
// match is the verified common ancestor — never a guess.
//
// Everything recorded above the verified common ancestor — including
// stale entries the detector never independently saw a replacement for
// — is reported as orphaned via OldTip (the ring's current highest
// height) and Depth. That is what lets a single call surface a reorg
// deeper than one block even when only the bare new tip was ever
// delivered.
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
		var err error
		if !haveParent {
			// We have no record of b's immediate parent at all. If the
			// ring is otherwise empty, that's just a cold start and is
			// harmless. But if we DO have other history and still don't
			// have this specific height, there's a genuine gap: nothing
			// was ever recorded there to compare against, so a reorg
			// hiding inside that gap would be invisible to us either
			// way. Report that once rather than silently assuming
			// "clean" — but see the RecordBlock call below for why this
			// must not stop the ring from advancing.
			if _, ok := r.currentTip(); ok {
				err = fmt.Errorf(
					"chain: reorg: block %d has no recorded parent at height %d — cannot verify continuity with recorded history",
					b.Number, parentHeight,
				)
			}
		}
		// Record regardless of whether continuity could be verified.
		// An earlier version of this check returned before recording,
		// which meant the ring's tip never advanced past the gap: every
		// subsequent block failed the exact same check forever (e.g.
		// after any downtime longer than the lookback window — nothing
		// would ever get recorded again). Recording here means the gap
		// is reported once, not hidden, but does not permanently wedge
		// the detector: the very next block compares against b, which
		// is now present.
		r.RecordBlock(b)
		return nil, err
	}

	commonAncestor, err := r.findCommonAncestor(ctx, b)
	if err != nil {
		return nil, err
	}

	// oldTip is always >= commonAncestor here: commonAncestor was only
	// accepted by findCommonAncestor because it matched an existing ring
	// entry, and oldTip is defined as the ring's own maximum height — so
	// no defensive fallback is needed (or reachable) for this
	// subtraction.
	oldTip, _ := r.currentTip()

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

// findCommonAncestor walks backward from b's immediate parent height,
// height by height, verifying at each step whether the new fork's actual
// block there matches what this detector has recorded. It stops at the
// first match — the highest height both chains provably agree on — or
// fails once the walk exceeds maxLookback.
//
// At distance 1 (b's own parent, height b.Number-1), the new fork's hash
// at that height is already known: it's b.ParentHash itself, by the
// chain-protocol invariant that a block's parent is always exactly one
// height below it. No fetch is needed there. Every distance beyond that
// requires asking the chain directly (via BlockFetcher) what the new
// fork's block at that height actually is, since b carries no
// information about its grandparent or beyond.
func (r *ReorgDetector) findCommonAncestor(ctx context.Context, b *Block) (uint64, error) {
	if r.fetcher == nil {
		return 0, fmt.Errorf("chain: reorg: no BlockFetcher configured; cannot verify a common ancestor for block %d", b.Number)
	}

	lookback := uint64(r.maxLookback)
	for dist := uint64(1); dist <= lookback && dist <= b.Number; dist++ {
		h := b.Number - dist
		ringEntry, haveRing := r.knownBlocks[h]
		if !haveRing {
			// Nothing recorded at this height to compare against;
			// neither confirms nor refutes agreement, so keep walking.
			continue
		}

		var newForkHash string
		if dist == 1 {
			newForkHash = b.ParentHash
		} else {
			trueBlock, err := r.fetcher.BlockByNumber(ctx, h)
			if err != nil {
				return 0, fmt.Errorf("chain: reorg: fetch block %d verifying common ancestor for block %d: %w", h, b.Number, err)
			}
			newForkHash = trueBlock.Hash
		}

		if ringEntry.Hash == newForkHash {
			return h, nil
		}
	}

	return 0, fmt.Errorf(
		"chain: reorg: no common ancestor for block %d within lookback of %d blocks — reorg exceeds tracked window",
		b.Number, r.maxLookback,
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
