package chain

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Fix note (round 2 of review): round 1 computed a "common ancestor" by
// subtracting one from whichever height a same-height or parent-hash
// conflict proved wrong. That arithmetic was never actually verified
// against the new fork beyond one level deep — a single incoming block
// only ever carries one fact about the new fork (its own parent's hash),
// so any deeper claim was fabricated, not observed. A new-tip-only
// delivery (exactly what a real newHeads subscription sends when a
// longer fork wins, since the ingestor's own backfill only ever walks
// forward) silently under-orphaned every block below the immediate
// parent.
//
// findCommonAncestor (reorg.go) now walks backward and *fetches* the new
// fork's actual block at each candidate height via a BlockFetcher,
// comparing hashes until one matches. These tests use a fakeFetcher so
// that scenario — a bare new tip several blocks above the true fork
// point, with no intermediate blocks ever delivered — can finally be
// exercised with physically realizable data instead of an impossible
// fixture.

// fakeFetcher is a test double for BlockFetcher: returns whichever block
// the test configures at a given height, or an error for any height the
// test didn't set up (so an unexpected/excess fetch call fails loudly
// instead of silently returning a zero value).
type fakeFetcher struct {
	blocks map[uint64]*Block
	calls  []uint64
}

func newFakeFetcher() *fakeFetcher {
	return &fakeFetcher{blocks: map[uint64]*Block{}}
}

func (f *fakeFetcher) set(n uint64, hash, parentHash string) {
	f.blocks[n] = &Block{Number: n, Hash: hash, ParentHash: parentHash, Timestamp: time.Now()}
}

func (f *fakeFetcher) BlockByNumber(ctx context.Context, n uint64) (*Block, error) {
	f.calls = append(f.calls, n)
	b, ok := f.blocks[n]
	if !ok {
		return nil, fmt.Errorf("fakeFetcher: no block configured for height %d", n)
	}
	return b, nil
}

func chainBlock(n uint64, hash, parentHash string) *Block {
	return &Block{Number: n, Hash: hash, ParentHash: parentHash, Timestamp: time.Now()}
}

// TestReorgDetector_DetectsSimpleReorg is the task brief's Step-1
// scenario, restored (with its one-character repair from round 1: the
// new block's ParentHash "0x9" -> "0x10", matching what's actually
// recorded at height 10): the ring already has a block recorded at
// height 11, and a *different* block also claiming height 11 arrives,
// correctly rooted at the unchanged block 10. This resolves at distance
// 1 in the walk (b's own ParentHash directly matches ring[10]), so no
// fetch is needed — the fakeFetcher here is never called.
func TestReorgDetector_DetectsSimpleReorg(t *testing.T) {
	fetcher := newFakeFetcher()
	detector := NewReorgDetector(fetcher, 64)
	detector.knownBlocks[10] = &Block{Number: 10, Hash: "0x10", ParentHash: "0x9"}
	detector.knownBlocks[11] = &Block{Number: 11, Hash: "0x11", ParentHash: "0x10"}

	ev, err := detector.CheckAncestor(context.Background(), &Block{Number: 11, Hash: "0xNEW11", ParentHash: "0x10"})
	require.NoError(t, err)
	require.NotNil(t, ev)
	assert.Equal(t, uint64(11), ev.OldTip)
	assert.Equal(t, uint64(11), ev.NewTip)
	assert.Equal(t, uint64(10), ev.CommonAncestor)
	assert.Equal(t, 1, ev.Depth)
	assert.Empty(t, fetcher.calls, "the parent hash is already known from b itself; no fetch should be needed")
}

// TestReorgDetector_DetectsDeepReorg_BareTipDelivery is the exact
// scenario round 2 review flagged as under-orphaned: the ring holds the
// old chain 10..13, the fork actually happened at 10, and the node
// delivers only the new tip (14) directly — the shape a real newHeads
// subscription produces when a longer fork wins, since the ingestor's
// backfill only ever walks forward and never re-fetches heights it
// already dispatched. No intermediate new-fork block (11b, 12b, 13b) is
// ever shown to the detector directly; it must fetch them itself to
// verify how deep the reorg goes.
func TestReorgDetector_DetectsDeepReorg_BareTipDelivery(t *testing.T) {
	oldChain := []*Block{
		chainBlock(10, "h10", "h9"),
		chainBlock(11, "h11a", "h10"),
		chainBlock(12, "h12a", "h11a"),
		chainBlock(13, "h13a", "h12a"), // old tip
	}
	fetcher := newFakeFetcher()
	// The new fork's actual blocks, as they'd be returned by an RPC node
	// whose canonical view already reflects the reorg. Block 10 is
	// unchanged (the true fork point); 11, 12 belong to the new fork.
	fetcher.set(10, "h10", "h9")
	fetcher.set(11, "h11b", "h10")
	fetcher.set(12, "h12b", "h11b")

	detector := NewReorgDetector(fetcher, 64)
	for _, b := range oldChain {
		detector.RecordBlock(b)
	}

	// The bare new tip: parent claims a block (h13b) this detector has
	// never seen.
	ev, err := detector.CheckAncestor(context.Background(), chainBlock(14, "h14b", "h13b"))
	require.NoError(t, err)
	require.NotNil(t, ev)
	assert.Equal(t, uint64(13), ev.OldTip)
	assert.Equal(t, uint64(14), ev.NewTip)
	assert.Equal(t, uint64(10), ev.CommonAncestor, "must be the verified fork point (10), not a fabricated one level below the immediate parent (12)")
	assert.Equal(t, 3, ev.Depth, "blocks 11, 12, and 13 all belonged to the abandoned fork")

	// The walk fetches heights 12, 11, and 10 (distances 2, 3, 4); height
	// 13 (distance 1) is resolved directly from b.ParentHash, no fetch.
	assert.ElementsMatch(t, []uint64{12, 11, 10}, fetcher.calls)

	for _, orphanedHeight := range []uint64{11, 12, 13} {
		_, has := detector.knownBlocks[orphanedHeight]
		assert.Falsef(t, has, "orphaned block %d should be evicted from the ring", orphanedHeight)
	}
	_, has10 := detector.knownBlocks[10]
	assert.True(t, has10, "verified common ancestor must remain in the ring")
}

// TestReorgDetector_DetectsDeepReorg_SequentialDelivery proves the same
// underlying reorg as the bare-tip test above still resolves correctly
// when the new fork's blocks are instead delivered one at a time (e.g.
// backfilled), confirming both delivery shapes agree on the same answer.
func TestReorgDetector_DetectsDeepReorg_SequentialDelivery(t *testing.T) {
	fetcher := newFakeFetcher()
	fetcher.set(10, "h10", "h9")

	detector := NewReorgDetector(fetcher, 64)
	detector.RecordBlock(chainBlock(9, "h9", "h8"))
	detector.RecordBlock(chainBlock(10, "h10", "h9"))
	detector.RecordBlock(chainBlock(11, "h11a", "h10"))
	detector.RecordBlock(chainBlock(12, "h12a", "h11a"))
	detector.RecordBlock(chainBlock(13, "h13a", "h12a")) // old tip

	// The new fork's block 11 arrives first, still correctly rooted at
	// the unchanged block 10 — resolved at distance 1, no fetch needed.
	ev, err := detector.CheckAncestor(context.Background(), chainBlock(11, "h11b", "h10"))
	require.NoError(t, err)
	require.NotNil(t, ev)
	assert.Equal(t, uint64(13), ev.OldTip)
	assert.Equal(t, uint64(10), ev.CommonAncestor)
	assert.Equal(t, 3, ev.Depth)
}

// TestReorgDetector_NoCommonAncestor_ReturnsError proves that when a
// reorg's fork point lies outside the lookback window, CheckAncestor
// fails loudly with a clear error instead of guessing at a common
// ancestor it has no evidence for — even after genuinely fetching and
// comparing every candidate height within the window.
func TestReorgDetector_NoCommonAncestor_ReturnsError(t *testing.T) {
	fetcher := newFakeFetcher()
	// The new fork's blocks at 9 and 8 both disagree with what's
	// recorded, so no height within the (small, 3-block) lookback
	// window agrees.
	fetcher.set(9, "h9-fork", "h8-fork")
	fetcher.set(8, "h8-fork", "h7-fork")

	detector := NewReorgDetector(fetcher, 3) // small window to make the test cheap
	detector.RecordBlock(chainBlock(8, "h8", "h7"))
	detector.RecordBlock(chainBlock(9, "h9", "h8"))
	detector.RecordBlock(chainBlock(10, "h10", "h9")) // old tip

	ev, err := detector.CheckAncestor(context.Background(), chainBlock(11, "h11-new", "hX-never-seen"))
	require.Error(t, err)
	assert.Nil(t, ev)
	assert.Contains(t, err.Error(), "no common ancestor")
	assert.ElementsMatch(t, []uint64{9, 8}, fetcher.calls, "must have genuinely tried both remaining heights in the window before giving up")
}

// TestReorgDetector_CheckAncestor_SmallBlockNumbers_NoUnderflow proves
// CheckAncestor terminates safely (no uint64 underflow) when the chain
// is only one block deep — the case a naive `for n := b.Number-1; ...;
// n--` walk mishandles because n can wrap past zero. Here the conflict's
// only possible common ancestor would be below genesis, which is
// correctly reported as unresolvable rather than wrapping around.
func TestReorgDetector_CheckAncestor_SmallBlockNumbers_NoUnderflow(t *testing.T) {
	fetcher := newFakeFetcher()
	detector := NewReorgDetector(fetcher, 64)
	detector.RecordBlock(chainBlock(0, "0xgenesis", ""))

	ev, err := detector.CheckAncestor(context.Background(), chainBlock(1, "0x1-new", "0xnot-genesis"))
	require.Error(t, err)
	assert.Nil(t, ev)
	assert.Contains(t, err.Error(), "no common ancestor")
	assert.Empty(t, fetcher.calls, "distance 1 resolves from b.ParentHash directly; no fetch, and no further distance is reachable below genesis")
}

// TestReorgDetector_CleanExtension_NoReorg proves the ordinary case — a
// block whose parent hash matches what's recorded, at a height not
// already occupied by something else — reports no reorg and needs no
// fetch at all.
func TestReorgDetector_CleanExtension_NoReorg(t *testing.T) {
	fetcher := newFakeFetcher()
	detector := NewReorgDetector(fetcher, 64)
	detector.RecordBlock(chainBlock(10, "0x10", "0x9"))

	ev, err := detector.CheckAncestor(context.Background(), chainBlock(11, "0x11", "0x10"))
	require.NoError(t, err)
	assert.Nil(t, ev)
	assert.Empty(t, fetcher.calls)
}

// TestReorgDetector_FirstBlockEver_NoReorg proves the detector doesn't
// treat "we have no history yet" as a reorg: the very first block it
// ever sees has no prior block to compare against, and no error either.
func TestReorgDetector_FirstBlockEver_NoReorg(t *testing.T) {
	fetcher := newFakeFetcher()
	detector := NewReorgDetector(fetcher, 64)

	ev, err := detector.CheckAncestor(context.Background(), chainBlock(500, "0x500", "0x499"))
	require.NoError(t, err)
	assert.Nil(t, ev)
}

// TestReorgDetector_NoRecordedParent_ReturnsErrorButRecordsBlock proves
// two things about a block landing far beyond the ring's current tip
// with nothing recorded to compare it against: (1) it is reported as
// unverifiable rather than silently accepted as a clean extension, and
// (2) — unlike an earlier version of this check — it is still recorded,
// so the very next block is compared against *it* and proceeds normally.
// A policy that both refuses to verify *and* refuses to advance would
// wedge the detector permanently after any sufficiently long outage,
// since every subsequent block would fail the identical check forever.
func TestReorgDetector_NoRecordedParent_ReturnsErrorButRecordsBlock(t *testing.T) {
	fetcher := newFakeFetcher()
	detector := NewReorgDetector(fetcher, 64)
	detector.RecordBlock(chainBlock(10, "0x10", "0x9"))

	ev, err := detector.CheckAncestor(context.Background(), chainBlock(200, "0x200", "0xirrelevant"))
	require.Error(t, err)
	assert.Nil(t, ev)
	assert.Contains(t, err.Error(), "cannot verify continuity")

	_, recorded := detector.knownBlocks[200]
	assert.True(t, recorded, "the block must still be recorded despite the error, or the detector wedges forever")

	// The very next block, correctly rooted at 200, must proceed cleanly
	// — proving the gap did not permanently jam the detector.
	ev2, err2 := detector.CheckAncestor(context.Background(), chainBlock(201, "0x201", "0x200"))
	require.NoError(t, err2)
	assert.Nil(t, ev2)
}

// TestReorgDetector_RecordBlock_EvictsOldEntries proves the ring stays
// bounded: entries more than maxLookback blocks behind the current tip
// are evicted as new blocks arrive, while the tip's full lookback window
// (inclusive) is retained. Each height gets its own hash/parent pair
// (rather than a single literal reused everywhere) so this reads as data
// a real chain could produce.
func TestReorgDetector_RecordBlock_EvictsOldEntries(t *testing.T) {
	fetcher := newFakeFetcher()
	detector := NewReorgDetector(fetcher, 3)
	for n := uint64(1); n <= 4; n++ {
		detector.RecordBlock(chainBlock(n, fmt.Sprintf("h%d", n), fmt.Sprintf("h%d", n-1)))
	}
	// tip=4 <= lookback(3): nothing old enough to evict yet.
	assert.Len(t, detector.knownBlocks, 4)

	detector.RecordBlock(chainBlock(5, "h5", "h4"))

	// tip=5, retains [tip-3, tip] = [2, 5]: block 1 is now evicted.
	assert.Len(t, detector.knownBlocks, 4)
	_, has1 := detector.knownBlocks[1]
	assert.False(t, has1, "block 1 should have been evicted once it fell outside the lookback window")
	_, has2 := detector.knownBlocks[2]
	assert.True(t, has2, "block 2 is exactly at the lookback boundary and must be retained")
	_, has5 := detector.knownBlocks[5]
	assert.True(t, has5, "the newly recorded block must remain")
}

// TestReorgDetector_RecordBlock_EvictsByRingMax_NotJustIncomingHeight
// proves eviction is computed from the ring's actual highest recorded
// height, not from whatever height the current call happens to record:
// recording several descending, older heights after a high tip must not
// let the ring grow past its bound.
func TestReorgDetector_RecordBlock_EvictsByRingMax_NotJustIncomingHeight(t *testing.T) {
	fetcher := newFakeFetcher()
	detector := NewReorgDetector(fetcher, 4)
	detector.RecordBlock(chainBlock(1000, "h1000", "h999"))

	for _, n := range []uint64{900, 800, 700, 600, 500} {
		detector.RecordBlock(chainBlock(n, fmt.Sprintf("h%d", n), fmt.Sprintf("h%d", n-1)))
	}

	assert.LessOrEqual(t, len(detector.knownBlocks), 5, // lookback(4)+1
		"eviction must key off the ring's max height (1000), not each call's own (descending) height")
	_, has500 := detector.knownBlocks[500]
	assert.False(t, has500, "block 500 is far more than 4 blocks behind the ring's real tip (1000) and must be evicted")
}

// TestReorgDetector_CheckAncestor_UsesNowFuncForDetectedAt proves
// ReorgEvent.DetectedAt comes from the nowFunc seam (so tests elsewhere
// can control it), not an unconditional time.Now() call baked into the
// method.
func TestReorgDetector_CheckAncestor_UsesNowFuncForDetectedAt(t *testing.T) {
	fixed := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	original := nowFunc
	nowFunc = func() time.Time { return fixed }
	defer func() { nowFunc = original }()

	fetcher := newFakeFetcher()
	detector := NewReorgDetector(fetcher, 64)
	detector.knownBlocks[10] = &Block{Number: 10, Hash: "0x10", ParentHash: "0x9"}
	detector.knownBlocks[11] = &Block{Number: 11, Hash: "0x11", ParentHash: "0x10"}

	ev, err := detector.CheckAncestor(context.Background(), &Block{Number: 11, Hash: "0xNEW11", ParentHash: "0x10"})
	require.NoError(t, err)
	require.NotNil(t, ev)
	assert.True(t, ev.DetectedAt.Equal(fixed), "DetectedAt must come from nowFunc")
}

// TestReorgDetector_HandleBlock_ZeroValueWhenNoReorg exercises the
// interface documented for this task (HandleBlock returning a zero
// ReorgEvent rather than a nil pointer) directly, since CheckAncestor is
// the primary implementation the rest of the tests drive.
func TestReorgDetector_HandleBlock_ZeroValueWhenNoReorg(t *testing.T) {
	fetcher := newFakeFetcher()
	detector := NewReorgDetector(fetcher, 64)
	detector.RecordBlock(chainBlock(10, "0x10", "0x9"))

	ev, err := detector.HandleBlock(context.Background(), chainBlock(11, "0x11", "0x10"))
	require.NoError(t, err)
	assert.Equal(t, ReorgEvent{}, ev)
}

// TestReorgDetector_HandleBlock_ReturnsReorg proves HandleBlock surfaces
// a real, verified reorg too, not just the no-op path: block 12 arrives
// claiming a parent hash that disagrees with what's recorded at height
// 11, and the walk verifies height 10 (fetched, since it's distance 2)
// as the point both chains still agree on.
func TestReorgDetector_HandleBlock_ReturnsReorg(t *testing.T) {
	fetcher := newFakeFetcher()
	fetcher.set(10, "0x10", "0x9") // unchanged ancestor, as the new fork's node would report it

	detector := NewReorgDetector(fetcher, 64)
	detector.RecordBlock(chainBlock(10, "0x10", "0x9"))
	detector.RecordBlock(chainBlock(11, "0x11", "0x10"))

	ev, err := detector.HandleBlock(context.Background(), chainBlock(12, "0x12-new", "0xnot-0x11"))
	require.NoError(t, err)
	assert.Equal(t, uint64(11), ev.OldTip)
	assert.Equal(t, uint64(10), ev.CommonAncestor)
	assert.Equal(t, 1, ev.Depth)
}
