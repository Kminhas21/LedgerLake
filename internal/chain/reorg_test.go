package chain

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Note on this file's fixtures vs. the task brief's sketch: the brief's
// TestReorgDetector_DetectsSimpleReorg pre-populates knownBlocks[10] and
// knownBlocks[11], then feeds in a *new* block also numbered 11 whose
// ParentHash is "0x9" — a hash no recorded block ever has (block 9's hash
// was never stored, only referenced as block 10's ParentHash). No sound
// ancestor-hash walk can produce that test's asserted
// OldTip=11/CommonAncestor=10/Depth=1 from that input: it's internally
// inconsistent fixture data, not a defect in the walk. The tests below
// exercise the same scenarios (simple depth-1 reorg, depth>1 reorg, no
// common ancestor, underflow-safety on small block numbers) with
// consistent chain data instead.

func chainBlock(n uint64, hash, parentHash string) *Block {
	return &Block{Number: n, Hash: hash, ParentHash: parentHash, Timestamp: time.Now()}
}

// TestReorgDetector_DetectsSimpleReorg proves the simplest reorg case: a
// new tip arrives whose declared parent is the block *below* the one we
// last recorded at that height, i.e. exactly one block (the old tip) gets
// orphaned.
func TestReorgDetector_DetectsSimpleReorg(t *testing.T) {
	detector := NewReorgDetector(64)
	detector.RecordBlock(chainBlock(9, "0x9", "0x8"))
	detector.RecordBlock(chainBlock(10, "0x10", "0x9"))
	detector.RecordBlock(chainBlock(11, "0x11", "0x10")) // old tip

	// New tip (12) claims block 10 as its parent, skipping over the old
	// block 11 entirely: block 11 was replaced.
	ev, err := detector.CheckAncestor(context.Background(), chainBlock(12, "0x12-new", "0x10"))
	require.NoError(t, err)
	require.NotNil(t, ev)
	assert.Equal(t, uint64(11), ev.OldTip)
	assert.Equal(t, uint64(12), ev.NewTip)
	assert.Equal(t, uint64(10), ev.CommonAncestor)
	assert.Equal(t, 1, ev.Depth)
}

// TestReorgDetector_DetectsDeepReorg proves a reorg spanning more than one
// block is reported correctly from a *single* new block, even though the
// detector never independently saw a replacement for every orphaned
// height — this is the realistic case: the ingestor only ever hands the
// detector the new tip, not the whole alternate chain.
func TestReorgDetector_DetectsDeepReorg(t *testing.T) {
	detector := NewReorgDetector(64)
	detector.RecordBlock(chainBlock(9, "0x9", "0x8"))
	detector.RecordBlock(chainBlock(10, "0x10", "0x9"))
	detector.RecordBlock(chainBlock(11, "0x11", "0x10"))
	detector.RecordBlock(chainBlock(12, "0x12", "0x11")) // old tip

	// New tip (13) claims block 10 as its parent: blocks 11 and 12 both
	// belonged to the abandoned fork.
	ev, err := detector.CheckAncestor(context.Background(), chainBlock(13, "0x13-new", "0x10"))
	require.NoError(t, err)
	require.NotNil(t, ev)
	assert.Equal(t, uint64(12), ev.OldTip)
	assert.Equal(t, uint64(13), ev.NewTip)
	assert.Equal(t, uint64(10), ev.CommonAncestor)
	assert.Equal(t, 2, ev.Depth)

	// The orphaned heights (11, 12) should have been evicted from the
	// ring; the common ancestor and the new tip remain.
	_, has11 := detector.knownBlocks[11]
	_, has12 := detector.knownBlocks[12]
	assert.False(t, has11, "orphaned block 11 should be evicted from the ring")
	assert.False(t, has12, "orphaned block 12 should be evicted from the ring")
	_, has10 := detector.knownBlocks[10]
	assert.True(t, has10, "common ancestor must remain in the ring")
}

// TestReorgDetector_NoCommonAncestor_ReturnsError proves that when a
// reorg's fork point lies outside the lookback window, CheckAncestor
// fails loudly with a clear error instead of guessing at a common
// ancestor it has no evidence for.
func TestReorgDetector_NoCommonAncestor_ReturnsError(t *testing.T) {
	detector := NewReorgDetector(3) // small window to make the test cheap
	detector.RecordBlock(chainBlock(8, "0x8", "0x7"))
	detector.RecordBlock(chainBlock(9, "0x9", "0x8"))
	detector.RecordBlock(chainBlock(10, "0x10", "0x9")) // old tip

	// New tip claims a parent hash that matches nothing within the
	// 3-block lookback (8, 9, 10 are all it has).
	ev, err := detector.CheckAncestor(context.Background(), chainBlock(11, "0x11-new", "0xnever-seen"))
	require.Error(t, err)
	assert.Nil(t, ev)
	assert.Contains(t, err.Error(), "no common ancestor")
}

// TestReorgDetector_CheckAncestor_SmallBlockNumbers_NoUnderflow proves the
// backward walk terminates safely (no uint64 underflow / runaway loop)
// when the chain is only one or two blocks deep — the case a naive
// `for n := b.Number-1; ...; n--` walk mishandles because n can wrap
// past zero.
func TestReorgDetector_CheckAncestor_SmallBlockNumbers_NoUnderflow(t *testing.T) {
	detector := NewReorgDetector(64)
	detector.RecordBlock(chainBlock(0, "0xgenesis", ""))

	// maxLookback (64) is far larger than b.Number (1). A naive
	// `for n := b.Number-1; ...; n--` walk decrements n past 0 and wraps
	// around to the top of the uint64 range instead of stopping — this
	// asserts the walk instead stops cleanly at block 0 and reports "no
	// common ancestor" rather than hanging or panicking on a bogus map
	// key.
	ev, err := detector.CheckAncestor(context.Background(), chainBlock(1, "0x1-new", "0xnot-genesis"))
	require.Error(t, err)
	assert.Nil(t, ev)
	assert.Contains(t, err.Error(), "no common ancestor")
}

// TestReorgDetector_CleanExtension_NoReorg proves the ordinary case — a
// block whose parent hash matches what's recorded — reports no reorg.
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

// TestReorgDetector_RecordBlock_EvictsOldEntries proves the ring stays
// bounded to maxLookback blocks: entries older than that are evicted as
// new blocks arrive.
func TestReorgDetector_RecordBlock_EvictsOldEntries(t *testing.T) {
	detector := NewReorgDetector(3)
	for n := uint64(1); n <= 3; n++ {
		detector.RecordBlock(chainBlock(n, "h", "p"))
	}
	assert.Len(t, detector.knownBlocks, 3)

	detector.RecordBlock(chainBlock(4, "h4", "h3"))

	// maxLookback=3, tip=4, cutoff=4-3=1: block 1 is now old enough to evict.
	assert.Len(t, detector.knownBlocks, 3)
	_, has1 := detector.knownBlocks[1]
	assert.False(t, has1, "block 1 should have been evicted once it fell outside the lookback window")
	_, has4 := detector.knownBlocks[4]
	assert.True(t, has4, "the newly recorded block must remain")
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
// a real reorg too, not just the no-op path.
func TestReorgDetector_HandleBlock_ReturnsReorg(t *testing.T) {
	detector := NewReorgDetector(64)
	detector.RecordBlock(chainBlock(10, "0x10", "0x9"))
	detector.RecordBlock(chainBlock(11, "0x11", "0x10"))

	ev, err := detector.HandleBlock(context.Background(), chainBlock(12, "0x12-new", "0x10"))
	require.NoError(t, err)
	assert.Equal(t, uint64(11), ev.OldTip)
	assert.Equal(t, uint64(10), ev.CommonAncestor)
	assert.Equal(t, 1, ev.Depth)
}
