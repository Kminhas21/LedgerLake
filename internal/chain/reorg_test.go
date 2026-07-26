package chain

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Fix note (post-review): an earlier version of this file discarded the
// brief's Step-1 scenario entirely, on the theory that its fixture was
// unrepairable. That diagnosis was half right: with the fixture as
// written (new block 11's ParentHash "0x9" — a hash nothing in the ring
// ever has, since block 9 itself was never recorded, only referenced as
// block 10's ParentHash), no hash-verifying algorithm can place the
// common ancestor at height 10. But the defect is exactly one wrong
// string, not the scenario: repairing that ParentHash to "0x10" (the
// hash actually recorded at height 10) makes the fixture consistent, and
// TestReorgDetector_DetectsSimpleReorg below restores it with that one
// fix, keeping the brief's literal setup and assertions otherwise intact.
//
// The previous version's replacement tests were also flagged as
// physically impossible: they had a block's ParentHash equal to a ring
// hash more than one height below it (e.g. block 13's parent matching
// height 10's hash) — which no real chain can produce, because a block's
// parent is always exactly one height below it. That invariant is also
// why CheckAncestor no longer searches the ring for a ParentHash match
// at arbitrary heights (see reorg.go's CheckAncestor doc): a hash belongs
// to exactly one height, so a match can only ever occur at b.Number-1.
// Depth > 1 is instead detected by combining a same-height replacement
// or parent mismatch (both directly verifiable from a single incoming
// block) with however much *stale* ring history still sits above it —
// see TestReorgDetector_DetectsDeepReorg.

func chainBlock(n uint64, hash, parentHash string) *Block {
	return &Block{Number: n, Hash: hash, ParentHash: parentHash, Timestamp: time.Now()}
}

// TestReorgDetector_DetectsSimpleReorg is the task brief's Step-1
// scenario, restored: the ring already has a block recorded at height
// 11, and a *different* block also claiming height 11 arrives. Its
// parent hash ("0x10") correctly matches what's recorded at height 10,
// so the replacement is exactly one block deep.
func TestReorgDetector_DetectsSimpleReorg(t *testing.T) {
	detector := NewReorgDetector(64)
	detector.knownBlocks[10] = &Block{Number: 10, Hash: "0x10", ParentHash: "0x9"}
	detector.knownBlocks[11] = &Block{Number: 11, Hash: "0x11", ParentHash: "0x10"}

	// A different block also claiming height 11 arrives, correctly
	// rooted at the unchanged block 10.
	ev, err := detector.CheckAncestor(context.Background(), &Block{Number: 11, Hash: "0xNEW11", ParentHash: "0x10"})
	require.NoError(t, err)
	require.NotNil(t, ev)
	assert.Equal(t, uint64(11), ev.OldTip)
	assert.Equal(t, uint64(11), ev.NewTip)
	assert.Equal(t, uint64(10), ev.CommonAncestor)
	assert.Equal(t, 1, ev.Depth)
}

// TestReorgDetector_DetectsDeepReorg proves a reorg spanning more than
// one block is reported correctly from a *single* new block, without
// ever having independently seen a replacement for every orphaned
// height. This is realistic, unlike a block whose parent hash points
// more than one height back (impossible on a real chain): here, block
// 11's replacement correctly points at the unchanged block 10 as its
// parent (exactly one height below, as any valid block must), and the
// still-present stale block 12 — built on the now-replaced 11 — is what
// reveals the reorg goes two blocks deep, not one.
func TestReorgDetector_DetectsDeepReorg(t *testing.T) {
	detector := NewReorgDetector(64)
	detector.RecordBlock(chainBlock(9, "h9", "h8"))
	detector.RecordBlock(chainBlock(10, "h10", "h9"))
	detector.RecordBlock(chainBlock(11, "h11-old", "h10"))
	detector.RecordBlock(chainBlock(12, "h12-old", "h11-old")) // stale tip, built on the soon-to-be-replaced 11

	// A different block 11 arrives, still correctly rooted at 10.
	ev, err := detector.CheckAncestor(context.Background(), chainBlock(11, "h11-new", "h10"))
	require.NoError(t, err)
	require.NotNil(t, ev)
	assert.Equal(t, uint64(12), ev.OldTip, "OldTip must include the stale block 12 we never saw a direct replacement for")
	assert.Equal(t, uint64(11), ev.NewTip)
	assert.Equal(t, uint64(10), ev.CommonAncestor)
	assert.Equal(t, 2, ev.Depth, "both 11 and 12 belonged to the abandoned fork")

	// The orphaned heights (11's old value, 12) should have been evicted
	// from the ring; the common ancestor and the new block remain.
	_, has12 := detector.knownBlocks[12]
	assert.False(t, has12, "orphaned block 12 should be evicted from the ring")
	assert.Equal(t, "h11-new", detector.knownBlocks[11].Hash, "the ring's entry at 11 must be the new block, not the orphaned old one")
	_, has10 := detector.knownBlocks[10]
	assert.True(t, has10, "common ancestor must remain in the ring")
}

// TestReorgDetector_NoCommonAncestor_ReturnsError proves that when a
// reorg's fork point lies outside the lookback window, CheckAncestor
// fails loudly with a clear error instead of guessing at a common
// ancestor it has no evidence for. It reaches that boundary the same
// way TestReorgDetector_DetectsDeepReorg finds a real one: a same-height
// replacement at the oldest height the ring still retains, whose
// parent (one level below, already evicted) can't be verified.
func TestReorgDetector_NoCommonAncestor_ReturnsError(t *testing.T) {
	detector := NewReorgDetector(3) // small window to make the test cheap
	for n := uint64(1); n <= 6; n++ {
		detector.RecordBlock(chainBlock(n, "h", "p"))
	}
	// maxLookback=3 retains heights [tip-3, tip] = [3, 6]; height 2 (and
	// its would-be common ancestor at 1) are already evicted.
	require.Contains(t, detector.knownBlocks, uint64(3))
	require.NotContains(t, detector.knownBlocks, uint64(2))

	// A different block also claiming the oldest retained height (3)
	// arrives, with no way to verify its parent (height 2 is gone).
	ev, err := detector.CheckAncestor(context.Background(), chainBlock(3, "h3-fork", "h2-fork"))
	require.Error(t, err)
	assert.Nil(t, ev)
	assert.Contains(t, err.Error(), "no common ancestor")
}

// TestReorgDetector_CheckAncestor_SmallBlockNumbers_NoUnderflow proves
// CheckAncestor terminates safely (no uint64 underflow) when the chain
// is only one block deep — the case a naive `for n := b.Number-1; ...;
// n--` walk mishandles because n can wrap past zero. Here the conflict's
// only possible common ancestor would be below genesis, which is
// correctly reported as unresolvable rather than wrapping around.
func TestReorgDetector_CheckAncestor_SmallBlockNumbers_NoUnderflow(t *testing.T) {
	detector := NewReorgDetector(64)
	detector.RecordBlock(chainBlock(0, "0xgenesis", ""))

	ev, err := detector.CheckAncestor(context.Background(), chainBlock(1, "0x1-new", "0xnot-genesis"))
	require.Error(t, err)
	assert.Nil(t, ev)
	assert.Contains(t, err.Error(), "no common ancestor")
}

// TestReorgDetector_CleanExtension_NoReorg proves the ordinary case — a
// block whose parent hash matches what's recorded, at a height not
// already occupied by something else — reports no reorg.
func TestReorgDetector_CleanExtension_NoReorg(t *testing.T) {
	detector := NewReorgDetector(64)
	detector.RecordBlock(chainBlock(10, "0x10", "0x9"))

	ev, err := detector.CheckAncestor(context.Background(), chainBlock(11, "0x11", "0x10"))
	require.NoError(t, err)
	assert.Nil(t, ev)
}

// TestReorgDetector_FirstBlockEver_NoReorg proves the detector doesn't
// treat "we have no history yet" as a reorg: the very first block it
// ever sees has no prior block to compare against.
func TestReorgDetector_FirstBlockEver_NoReorg(t *testing.T) {
	detector := NewReorgDetector(64)

	ev, err := detector.CheckAncestor(context.Background(), chainBlock(500, "0x500", "0x499"))
	require.NoError(t, err)
	assert.Nil(t, ev)
}

// TestReorgDetector_NoRecordedParent_FarAhead_ReturnsError proves that a
// block landing far beyond the ring's current tip, with nothing recorded
// to compare it against, is rejected rather than silently accepted as a
// clean extension — accepting it blind could paper over a reorg that
// happened entirely within the unrecorded gap.
func TestReorgDetector_NoRecordedParent_FarAhead_ReturnsError(t *testing.T) {
	detector := NewReorgDetector(64)
	detector.RecordBlock(chainBlock(10, "0x10", "0x9"))

	ev, err := detector.CheckAncestor(context.Background(), chainBlock(200, "0x200", "0xirrelevant"))
	require.Error(t, err)
	assert.Nil(t, ev)
	assert.Contains(t, err.Error(), "cannot verify continuity")
}

// TestReorgDetector_RecordBlock_EvictsOldEntries proves the ring stays
// bounded: entries more than maxLookback blocks behind the current tip
// are evicted as new blocks arrive, while the tip's full lookback window
// (inclusive) is retained.
func TestReorgDetector_RecordBlock_EvictsOldEntries(t *testing.T) {
	detector := NewReorgDetector(3)
	for n := uint64(1); n <= 4; n++ {
		detector.RecordBlock(chainBlock(n, "h", "p"))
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
	detector := NewReorgDetector(4)
	detector.RecordBlock(chainBlock(1000, "h1000", "h999"))

	for _, n := range []uint64{900, 800, 700, 600, 500} {
		detector.RecordBlock(chainBlock(n, "h", "p"))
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

	detector := NewReorgDetector(64)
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
	detector := NewReorgDetector(64)
	detector.RecordBlock(chainBlock(10, "0x10", "0x9"))

	ev, err := detector.HandleBlock(context.Background(), chainBlock(11, "0x11", "0x10"))
	require.NoError(t, err)
	assert.Equal(t, ReorgEvent{}, ev)
}

// TestReorgDetector_HandleBlock_ReturnsReorg proves HandleBlock surfaces
// a real reorg too, not just the no-op path: block 12 arrives claiming a
// parent hash that disagrees with what's recorded at height 11.
func TestReorgDetector_HandleBlock_ReturnsReorg(t *testing.T) {
	detector := NewReorgDetector(64)
	detector.RecordBlock(chainBlock(10, "0x10", "0x9"))
	detector.RecordBlock(chainBlock(11, "0x11", "0x10"))

	ev, err := detector.HandleBlock(context.Background(), chainBlock(12, "0x12-new", "0xnot-0x11"))
	require.NoError(t, err)
	assert.Equal(t, uint64(11), ev.OldTip)
	assert.Equal(t, uint64(10), ev.CommonAncestor)
	assert.Equal(t, 1, ev.Depth)
}
