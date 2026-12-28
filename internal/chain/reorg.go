package chain

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Sentinel errors returned by CheckAncestor. They exist so a caller can
// tell the three very different failure modes apart with errors.Is,
// instead of matching on message text:
//
//   - ErrChainGap is *advisory*. The detector has history, but nothing
//     recorded at this block's parent height, so it could not verify that
//     the chain is continuous. It has already recorded the block and made
//     forward progress; a caller should log this and carry on.
//   - ErrNoCommonAncestor is *fatal for this reorg*. A reorg was detected
//     but no common ancestor could be verified — the fork is deeper than
//     the tracked window, or recorded history has a hole below the fork
//     point. Nothing may be orphaned on the strength of a guess. A hole can
//     still be refilled or discarded, so Pipeline halts only without one.
//   - ErrFetchBlock is *fatal and probably transient*. Asking the chain
//     for a block on the new fork failed, or the answer failed its
//     provenance checks. Retrying may work; acting on it must not.
//   - ErrStaleBlock is *fatal for this block and probably transient*. The
//     arriving block contradicts what recorded history already asserts
//     sits at its height. See CheckDescendant.
var (
	ErrChainGap         = errors.New("chain: reorg: gap in recorded history")
	ErrNoCommonAncestor = errors.New("chain: reorg: no verified common ancestor")
	ErrFetchBlock       = errors.New("chain: reorg: block fetch failed")
	ErrStaleBlock       = errors.New("chain: reorg: block contradicts recorded history")
)

// defaultFetchTimeout bounds a single BlockByHash call during an ancestor
// walk. Without it, one unresponsive node could hold the caller's head
// loop for as many round trips as the lookback allows.
const defaultFetchTimeout = 5 * time.Second

// DefaultReorgLookback is how many blocks of history a ReorgDetector keeps when
// the caller does not choose. The number that matters is the time it covers:
// about 2 minutes at Base's measured rate of about five blocks a second
// (December 2026). It has to exceed the distance from the tip to the node's
// "safe" head, below which the node does not expect a reorg; that was measured
// at 86 and 222 blocks. If Base's block rate changes, revisit it.
const DefaultReorgLookback = 640

// BlockFetcher is the minimal capability ReorgDetector needs beyond its
// own in-memory ring: the ability to ask the chain for a specific block,
// *by hash*.
//
// By hash, not by height, and that distinction is the whole point. A
// height is not a stable identifier near the chain tip — the block sitting
// at height N can change the moment the chain reorganizes, and an HTTP
// request may well land on a different node than the one that pushed us
// the new head, with a slightly different view of which fork is canonical.
// A hash identifies exactly one block on exactly one fork, forever. Asking
// for a hash we already derived from a block we trust is what makes each
// fetched block *provably* part of the chain we are walking, rather than
// something that merely happens to sit at the right height.
//
// This mirrors what production indexers do: go-ethereum's own reorg
// handler steps back with GetHeader(head.ParentHash, ...), and Ponder's
// realtime reorg reconciliation walks with eth_getBlockByHash on the
// running parent hash.
type BlockFetcher interface {
	BlockByHash(ctx context.Context, hash string) (*Block, error)
}

var _ BlockFetcher = (*Client)(nil)

// ReorgDetector maintains a bounded, in-memory ring of the most recently
// seen blocks (keyed by height) and uses it, together with a BlockFetcher,
// to find the last block that the old and new chains provably agree on
// when the chain has reorganized.
//
// The ring is bounded to maxLookback entries and the ancestor walk is
// bounded the same way. A reorg reaching back further than that is either
// an extraordinarily deep reorganization (a sign something is very wrong
// upstream) or evidence that this detector's own history is incomplete.
// Either way, guessing at a common ancestor would silently corrupt the
// index, so the walk fails loudly instead of picking one.
type ReorgDetector struct {
	knownBlocks  map[uint64]*Block
	maxLookback  int
	fetcher      BlockFetcher
	fetchTimeout time.Duration
}

// nowFunc is a seam so tests can control ReorgEvent.DetectedAt without
// sleeping; production code always uses the real clock.
var nowFunc = time.Now

// NewReorgDetector creates a detector that keeps the last maxLookback
// blocks in memory and uses fetcher to walk the new fork when the ring
// alone isn't enough. maxLookback <= 0 falls back to DefaultReorgLookback.
func NewReorgDetector(fetcher BlockFetcher, maxLookback int) *ReorgDetector {
	if maxLookback <= 0 {
		maxLookback = DefaultReorgLookback
	}
	return &ReorgDetector{
		knownBlocks:  make(map[uint64]*Block),
		maxLookback:  maxLookback,
		fetcher:      fetcher,
		fetchTimeout: defaultFetchTimeout,
	}
}

// RecordBlock adds b to the ring and evicts anything more than
// maxLookback blocks behind the ring's current highest known height.
//
// Eviction is computed from the ring's actual maximum height (via
// currentTip), not from b.Number alone: keying eviction off "just this
// call's block height" would let older, higher entries linger forever
// whenever blocks are recorded out of ascending order, growing the ring
// unbounded.
//
// Deleting map entries while ranging over that same map is well-defined
// in Go — an entry removed mid-range is simply not produced by later
// iterations — so this needs no separate collect-then-delete pass.
func (r *ReorgDetector) RecordBlock(b *Block) {
	r.knownBlocks[b.Number] = b

	tip, _ := r.currentTip() // safe: the ring is non-empty now (we just inserted b)
	lookback := uint64(r.maxLookback)
	if tip <= lookback {
		// The chain isn't even maxLookback blocks old yet, so nothing can
		// be old enough to evict. Checking this first also avoids an
		// underflowing subtraction for small tip values.
		return
	}
	// Retain heights [tip-lookback, tip] — lookback+1 entries — so a reorg
	// whose common ancestor is exactly lookback blocks behind the tip is
	// still resolvable; anything older is evicted.
	cutoff := tip - lookback - 1
	for n := range r.knownBlocks {
		if n <= cutoff {
			delete(r.knownBlocks, n)
		}
	}
}

// reset empties the ring.
func (r *ReorgDetector) reset() { clear(r.knownBlocks) }

// hasHole reports whether a height below the ring's highest entry is missing
// while a lower one is present.
func (r *ReorgDetector) hasHole() bool {
	tip, _ := r.currentTip()
	for n := range r.knownBlocks {
		if _, ok := r.knownBlocks[n+1]; !ok && n != tip {
			return true
		}
	}
	return false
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

// CheckDescendant reports whether recorded history already asserts that a
// *different* block sits at b's height, by reading the parent link of the
// block recorded one height above it.
//
// It exists because a block obtained by *number* carries no proof that it
// is canonical. The ancestor walk is careful to fetch only by hash for
// exactly this reason (see BlockFetcher), but the ingestor's gap backfill
// necessarily asks for heights: `BlockByNumber(4)`. A peer that has not yet
// applied a reorg answers that with the block it used to have there, and
// nothing in the arriving block gives it away — its own parent link points
// at a perfectly valid ancestor one height below, so CheckAncestor sees no
// conflict at all.
//
// What does give it away is the block *above*. If the ring holds a block at
// b.Number+1, that block's ParentHash names the one block that can sit at
// b.Number on the chain the ring is tracking. A different hash arriving
// there is not a reorg — a reorg is something the new chain's own tip
// proves — it is an answer that contradicts what we already recorded, and
// acting on it splices two forks into one apparent chain.
//
// Two deliberate limits:
//
//   - It says nothing when the ring already holds an entry *at* b.Number.
//     That case is a same-height conflict, which CheckAncestor detects and
//     resolves properly, and refusing it here would block legitimate reorg
//     resolution.
//   - It is a check, not a resolution. It records nothing, prunes nothing
//     and consumes nothing, so the caller may safely retry: a lagging peer
//     that catches up answers correctly next time. It cannot distinguish a
//     stale answer from the chain genuinely reorging back onto a fork we
//     abandoned, or onto a third fork, because a backfilled block carries no
//     evidence either way — but rejecting is right in both cases. When the
//     same height keeps being rejected, the recorded block above it is what
//     is wrong, and Pipeline.reject discards it.
func (r *ReorgDetector) CheckDescendant(b *Block) error {
	if b == nil {
		return nil
	}
	if _, ok := r.knownBlocks[b.Number]; ok {
		return nil
	}
	child, ok := r.knownBlocks[b.Number+1]
	if !ok || child.ParentHash == b.Hash {
		return nil
	}
	return fmt.Errorf(
		"%w: offered block %s at height %d, but the recorded block at height %d names %s as its parent",
		ErrStaleBlock, b.Hash, b.Number, child.Number, child.ParentHash)
}

// CheckAncestor compares an incoming block b against the chain history
// this detector has recorded and reports whether the chain reorganized.
//
// It looks for one of two directly observable conflicts:
//
//  1. Same-height replacement: something is already recorded at b.Number
//     with a different hash. This is the shape a naive "does the parent
//     hash match" check misses entirely, because b's own parent link can
//     still point at a perfectly valid, unchanged ancestor.
//  2. Parent mismatch: the block recorded at b.Number-1 has a different
//     hash than the one b claims as its parent.
//
// Neither conflict, by itself, says how deep the reorg goes — b carries
// exactly one fact about its own fork (its parent's hash), which speaks
// only to height b.Number-1. findCommonAncestor does the rest by walking
// both chains down in lockstep, so the height it returns is one where two
// chained, verified hashes were compared and found equal — never a value
// arrived at by subtraction, and never a value read off a block whose
// membership in b's chain wasn't proven.
func (r *ReorgDetector) CheckAncestor(ctx context.Context, b *Block) (*ReorgEvent, error) {
	if b == nil {
		return nil, fmt.Errorf("chain: reorg: nil block")
	}

	// A re-delivery of a block we already recorded is a no-op. Heads can
	// legitimately arrive twice (a resubscribe replaying the tip, a caller
	// retrying after a downstream error), and treating a duplicate as new
	// is how a detector wedges: if the block previously raised an advisory
	// gap error and the caller aborted on it, the caller's own tip never
	// advanced, so it re-delivers the same block forever. Recognising it as
	// already-known breaks that loop.
	//
	// CONTRACT FOR THE CALLER (Task 6's sink): this makes a detected reorg
	// a *once-only* signal, so the sink must finish persisting it before
	// the head is acknowledged. By the time CheckAncestor returns a
	// ReorgEvent it has already recorded b and dropped the abandoned fork's
	// entries from the ring — the detector's state has moved on. If the
	// sink's MarkOrphaned then fails and the same head is redelivered, this
	// branch returns (nil, nil) and that reorg cannot be re-derived from
	// the detector; recovery has to come from the store (LastKnownBlock)
	// rather than from replaying the head. Concretely: do the orphaning and
	// the block write in one transaction, and treat a failure there as
	// fatal to the pipeline rather than something a retry of the same head
	// will fix.
	if existing, ok := r.knownBlocks[b.Number]; ok && existing.Hash == b.Hash {
		return nil, nil
	}

	if b.Number == 0 {
		// Genesis has no parent to compare against.
		r.RecordBlock(b)
		return nil, nil
	}

	_, sameHeightConflict := r.knownBlocks[b.Number] // a same-hash entry already returned above
	parent, haveParent := r.knownBlocks[b.Number-1]
	parentConflict := haveParent && parent.Hash != b.ParentHash

	if !sameHeightConflict && !parentConflict {
		var err error
		if !haveParent {
			// No record of b's immediate parent. With an empty ring that's
			// just a cold start and is harmless. With other history present
			// it is a genuine hole: nothing was ever recorded there to
			// compare against, so a reorg hiding inside it would be
			// invisible either way. Report it — advisory, not fatal — but
			// record b regardless so the ring's tip still advances and the
			// next block has something to compare against.
			if _, ok := r.currentTip(); ok {
				err = fmt.Errorf(
					"%w: block %d has no recorded parent at height %d, continuity unverified",
					ErrChainGap, b.Number, b.Number-1,
				)
			}
		}
		r.RecordBlock(b)
		return nil, err
	}

	oldTip, _ := r.currentTip() // non-empty: a conflict implies a ring entry exists

	commonAncestor, err := r.findCommonAncestor(ctx, b, oldTip)
	if err != nil {
		return nil, err
	}

	ev := &ReorgEvent{
		OldTip:         oldTip,
		NewTip:         b.Number,
		CommonAncestor: commonAncestor,
		Depth:          int(oldTip - commonAncestor),
		DetectedAt:     nowFunc(),
	}
	// Blocks above the common ancestor belonged to the abandoned fork; drop
	// them so the ring reflects the new canonical chain rather than stale
	// history from the fork that lost.
	for k := commonAncestor + 1; k <= oldTip; k++ {
		delete(r.knownBlocks, k)
	}
	r.RecordBlock(b)
	return ev, nil
}

// findCommonAncestor returns the highest height at which the chain we
// recorded and the chain b belongs to provably carry the same block.
//
// It is the same two-pointer walk go-ethereum's own core/blockchain.go
// reorg() uses: reduce both chains to a common height, then step both back
// one height at a time until their hashes match. The essential property —
// the one three earlier attempts at this function lacked — is that *both*
// pointers move by following a parent link, never by looking up a height:
//
//   - The new chain descends by fetching the block named by the hash we
//     currently hold and taking its ParentHash. Every hash in that
//     sequence is therefore reachable from b by a chain of parent links,
//     so a node with a stale or divergent view cannot slip a block from
//     another fork into the walk: either it has the exact block we asked
//     for, or the fetch fails loudly.
//   - The old chain descends through the ring's ParentHash fields. That
//     also means a *hole* in the ring is not automatically fatal: an entry
//     at height h+1 still tells us what the old chain had at height h,
//     even though the block itself was never recorded. Bridging the hole
//     this way is what keeps the walk from sailing past a height both
//     chains actually agree on and orphaning data that was canonical the
//     whole time. What we cannot do is descend *below* a hole, because
//     nothing tells us the old chain's hash at h-1 — and absence of data
//     is not evidence of agreement, so that case fails loudly.
func (r *ReorgDetector) findCommonAncestor(ctx context.Context, b *Block, ringTip uint64) (uint64, error) {
	if r.fetcher == nil {
		return 0, fmt.Errorf("%w: no BlockFetcher configured (block %d)", ErrNoCommonAncestor, b.Number)
	}

	// Reduce the longer chain to the height of the shorter one, so the two
	// pointers start level with each other.
	height := ringTip
	if b.Number < height {
		height = b.Number
	}

	newHash := b.Hash
	for n := b.Number; n > height; n-- {
		var err error
		if newHash, err = r.parentOfNewChain(ctx, b, newHash, n); err != nil {
			return 0, err
		}
	}

	tipBlock := r.knownBlocks[ringTip]
	oldHash := tipBlock.Hash
	for n := ringTip; n > height; n-- {
		var err error
		if oldHash, err = r.parentOfOldChain(oldHash, n); err != nil {
			return 0, err
		}
	}

	for steps := 0; steps <= r.maxLookback; steps++ {
		if err := ctx.Err(); err != nil {
			return 0, fmt.Errorf("chain: reorg: ancestor walk for block %d: %w", b.Number, err)
		}
		if oldHash == newHash {
			return height, nil
		}
		if height == 0 {
			// Distinct from running out of lookback: we did not stop early,
			// we ran out of chain. There is nothing below genesis, so the
			// two chains share no block at all.
			return 0, fmt.Errorf(
				"%w: block %d — walked back to genesis without the two chains ever agreeing",
				ErrNoCommonAncestor, b.Number,
			)
		}

		// The ring step is checked first because it is free: if recorded
		// history can't take us any lower, there is no point spending a
		// round trip fetching the new fork's next block.
		nextOld, err := r.parentOfOldChain(oldHash, height)
		if err != nil {
			return 0, err
		}
		nextNew, err := r.parentOfNewChain(ctx, b, newHash, height)
		if err != nil {
			return 0, err
		}
		newHash, oldHash, height = nextNew, nextOld, height-1
	}

	return 0, fmt.Errorf(
		"%w: block %d — the fork is deeper than the %d-block lookback window",
		ErrNoCommonAncestor, b.Number, r.maxLookback,
	)
}

// perFetchTimeout is how long a single BlockByHash call may take. It is
// read through this helper rather than off the field directly so that a
// zero-value ReorgDetector (one built as `&ReorgDetector{...}` rather than
// through NewReorgDetector, which a test or a future caller may well do)
// gets the default instead of a zero duration — context.WithTimeout(ctx, 0)
// is already expired, which would fail every fetch instantly.
func (r *ReorgDetector) perFetchTimeout() time.Duration {
	if r.fetchTimeout <= 0 {
		return defaultFetchTimeout
	}
	return r.fetchTimeout
}

// parentOfNewChain returns the hash of the block preceding hash (which
// sits at height) on the incoming block's chain.
func (r *ReorgDetector) parentOfNewChain(ctx context.Context, b *Block, hash string, height uint64) (string, error) {
	if height == b.Number && hash == b.Hash {
		// b carries its own parent link; no round trip needed for the
		// first step down.
		return b.ParentHash, nil
	}

	fetchCtx, cancel := context.WithTimeout(ctx, r.perFetchTimeout())
	defer cancel()

	fetched, err := r.fetcher.BlockByHash(fetchCtx, hash)
	if err != nil {
		return "", fmt.Errorf("%w: block %s (height %d) while walking back from block %d: %w",
			ErrFetchBlock, hash, height, b.Number, err)
	}
	// Everything below re-checks what we asked for against what came back.
	// BlockFetcher is a public interface and *Client is not its only
	// possible implementation, and provenance is the entire point of this
	// function — an unverified answer here is exactly the class of defect
	// this walk exists to prevent.
	if fetched == nil {
		return "", fmt.Errorf("%w: block %s: fetcher returned no block and no error", ErrFetchBlock, hash)
	}
	if fetched.Hash != hash {
		return "", fmt.Errorf("%w: asked for block %s but got %s", ErrFetchBlock, hash, fetched.Hash)
	}
	if fetched.Number != height {
		return "", fmt.Errorf("%w: block %s should sit at height %d but reports height %d",
			ErrFetchBlock, hash, height, fetched.Number)
	}
	return fetched.ParentHash, nil
}

// parentOfOldChain returns the hash the recorded chain had at height-1,
// given that it had oldHash at height.
//
// It reads the parent link off the ring entry at height, which is why a
// single missing entry lower down does not blind the walk. Once the entry
// at height itself is missing (or is a different block than the one we are
// tracking), the recorded chain's hash below it is simply unknown, and
// saying anything about it would be a guess.
func (r *ReorgDetector) parentOfOldChain(oldHash string, height uint64) (string, error) {
	entry, ok := r.knownBlocks[height]
	if !ok {
		return "", fmt.Errorf(
			"%w: nothing recorded at height %d, so the recorded chain's hash below it is unknown",
			ErrNoCommonAncestor, height,
		)
	}
	if entry.Hash != oldHash {
		return "", fmt.Errorf(
			"%w: recorded history is not self-consistent at height %d (have %s, expected %s)",
			ErrNoCommonAncestor, height, entry.Hash, oldHash,
		)
	}
	return entry.ParentHash, nil
}

// HandleBlock is CheckAncestor's value-typed counterpart, matching this
// task's documented interface (returning a zero ReorgEvent when there is
// no reorg) for callers that want a plain value rather than a *ReorgEvent
// they must nil-check.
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
