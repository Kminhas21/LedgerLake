package chain

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every fixture in this file is physically realizable: each block's parent
// hash is the hash of a block exactly one height below it, and no hash
// appears at two heights. That matters more here than in most test files —
// three earlier rounds of this detector "passed" against impossible data
// and shipped algorithms that could not work on a real chain.
//
// Naming convention: "h<height>" for the original chain, "h<height>b" (or
// "…alt") for a competing fork at the same height.

// fakeFetcher is a test double for BlockFetcher. It is keyed by hash — the
// same way the real interface is — so a test can model a node that simply
// does not have a block (the shape a node that hasn't applied a reorg
// takes) by leaving that hash out.
type fakeFetcher struct {
	byHash map[string]*Block
	calls  []string
	// hook, when set, runs instead of the map lookup, so a test can model
	// a slow, cancelling, or actively misbehaving node.
	hook func(ctx context.Context, hash string) (*Block, error)
}

func newFakeFetcher() *fakeFetcher {
	return &fakeFetcher{byHash: map[string]*Block{}}
}

// add registers a block so BlockByHash can return it.
func (f *fakeFetcher) add(b *Block) *fakeFetcher {
	f.byHash[b.Hash] = b
	return f
}

func (f *fakeFetcher) BlockByHash(ctx context.Context, hash string) (*Block, error) {
	f.calls = append(f.calls, hash)
	// A real client's HTTP/JSON-RPC round trip fails when the context is
	// already cancelled or past its deadline, so the fake must too. Without
	// this, a fake that just reads a map silently accepts an expired
	// context — and any test about timeout plumbing becomes vacuous,
	// passing whether the deadline is computed correctly or not at all.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if f.hook != nil {
		return f.hook(ctx, hash)
	}
	b, ok := f.byHash[hash]
	if !ok {
		// What a node that has never seen this fork actually answers.
		return nil, fmt.Errorf("fakeFetcher: no block with hash %s", hash)
	}
	return b, nil
}

func chainBlock(n uint64, hash, parentHash string) *Block {
	return &Block{Number: n, Hash: hash, ParentHash: parentHash, Timestamp: time.Now()}
}

// TestReorgDetector_DetectsSimpleReorg is the task brief's Step-1
// scenario: the ring has a block at height 11, and a different block also
// claiming height 11 arrives, correctly rooted at the unchanged block 10.
// The chains already agree one step down, which b's own parent link
// proves, so no fetch is needed.
func TestReorgDetector_DetectsSimpleReorg(t *testing.T) {
	fetcher := newFakeFetcher()
	detector := NewReorgDetector(fetcher, 64)
	detector.RecordBlock(chainBlock(10, "0x10", "0x9"))
	detector.RecordBlock(chainBlock(11, "0x11", "0x10"))

	ev, err := detector.CheckAncestor(context.Background(), chainBlock(11, "0xNEW11", "0x10"))
	require.NoError(t, err)
	require.NotNil(t, ev)
	assert.Equal(t, uint64(11), ev.OldTip)
	assert.Equal(t, uint64(11), ev.NewTip)
	assert.Equal(t, uint64(10), ev.CommonAncestor)
	assert.Equal(t, 1, ev.Depth)
	assert.Empty(t, fetcher.calls, "b's own parent link settles this; no round trip should be needed")
}

// TestReorgDetector_DetectsDeepReorg_BareTipDelivery covers a multi-block
// reorg delivered as a bare new tip — the shape a real newHeads
// subscription produces when a longer fork wins, since the ingestor's
// backfill only ever walks forward and never re-fetches heights it already
// dispatched. No intermediate new-fork block is ever handed to the
// detector; it must walk the new fork itself.
func TestReorgDetector_DetectsDeepReorg_BareTipDelivery(t *testing.T) {
	fetcher := newFakeFetcher().
		add(chainBlock(13, "h13b", "h12b")).
		add(chainBlock(12, "h12b", "h11b")).
		add(chainBlock(11, "h11b", "h10"))

	detector := NewReorgDetector(fetcher, 64)
	for _, b := range []*Block{
		chainBlock(10, "h10", "h9"),
		chainBlock(11, "h11a", "h10"),
		chainBlock(12, "h12a", "h11a"),
		chainBlock(13, "h13a", "h12a"), // old tip
	} {
		detector.RecordBlock(b)
	}

	ev, err := detector.CheckAncestor(context.Background(), chainBlock(14, "h14b", "h13b"))
	require.NoError(t, err)
	require.NotNil(t, ev)
	assert.Equal(t, uint64(13), ev.OldTip)
	assert.Equal(t, uint64(14), ev.NewTip)
	assert.Equal(t, uint64(10), ev.CommonAncestor)
	assert.Equal(t, 3, ev.Depth, "blocks 11, 12 and 13 all belonged to the abandoned fork")

	// Each fetched hash came from the ParentHash of the previously fetched
	// block, starting at b.ParentHash — that ordering is what makes the
	// fetched segment a chain anchored to b rather than three independent
	// spot checks.
	assert.Equal(t, []string{"h13b", "h12b", "h11b"}, fetcher.calls)

	for _, orphaned := range []uint64{11, 12, 13} {
		_, has := detector.knownBlocks[orphaned]
		assert.Falsef(t, has, "orphaned block %d should be evicted from the ring", orphaned)
	}
	_, has10 := detector.knownBlocks[10]
	assert.True(t, has10, "the verified common ancestor must remain in the ring")
}

// TestReorgDetector_DetectsDeepReorg_SequentialDelivery covers the *other*
// delivery shape for the same underlying reorg: instead of a bare new tip,
// the new fork's blocks arrive one at a time from height 11 upward (what a
// backfill produces). Both shapes must agree on the same fork point, and
// the follow-on blocks must then extend cleanly rather than each looking
// like a fresh reorg.
func TestReorgDetector_DetectsDeepReorg_SequentialDelivery(t *testing.T) {
	fetcher := newFakeFetcher()

	detector := NewReorgDetector(fetcher, 64)
	for _, b := range []*Block{
		chainBlock(9, "h9", "h8"),
		chainBlock(10, "h10", "h9"),
		chainBlock(11, "h11a", "h10"),
		chainBlock(12, "h12a", "h11a"),
		chainBlock(13, "h13a", "h12a"), // old tip
	} {
		detector.RecordBlock(b)
	}

	// The new fork's block 11 arrives first, still rooted at the unchanged
	// block 10 — settled by b's own parent link, so no round trip.
	ev, err := detector.CheckAncestor(context.Background(), chainBlock(11, "h11b", "h10"))
	require.NoError(t, err)
	require.NotNil(t, ev)
	assert.Equal(t, uint64(13), ev.OldTip)
	assert.Equal(t, uint64(10), ev.CommonAncestor,
		"must agree with the bare-tip delivery of the same reorg")
	assert.Equal(t, 3, ev.Depth)
	assert.Empty(t, fetcher.calls)

	// The rest of the new fork then extends cleanly: one reorg, not four.
	for _, b := range []*Block{
		chainBlock(12, "h12b", "h11b"),
		chainBlock(13, "h13b", "h12b"),
		chainBlock(14, "h14b", "h13b"),
	} {
		ev, err := detector.CheckAncestor(context.Background(), b)
		require.NoErrorf(t, err, "block %d should extend the new fork cleanly", b.Number)
		assert.Nilf(t, ev, "block %d is a plain extension, not a second reorg", b.Number)
	}
	assert.Empty(t, fetcher.calls, "sequential delivery never needs to walk the fork itself")
}

// TestReorgDetector_StaleFetcherView_FailsLoudly is the review probe that
// sank round 2: the new head arrives over the WebSocket, but the block
// fetch goes out over a separate HTTP connection, typically to a different
// load-balanced backend, which may not have applied the reorg yet.
//
// Because the walk asks for blocks *by hash*, a node that hasn't seen the
// new fork simply does not have h13b and says so. The old per-height
// version instead accepted whatever that node had at height 12 (h12a),
// concluded CommonAncestor=12, Depth=1, and left heights 11 and 12
// canonical forever. A loud error is the only acceptable answer here.
func TestReorgDetector_StaleFetcherView_FailsLoudly(t *testing.T) {
	// A node still on the OLD fork: it has h12a/h11a, and has never heard
	// of h13b.
	staleNode := newFakeFetcher().
		add(chainBlock(12, "h12a", "h11a")).
		add(chainBlock(11, "h11a", "h10")).
		add(chainBlock(10, "h10", "h9"))

	detector := NewReorgDetector(staleNode, 64)
	for _, b := range []*Block{
		chainBlock(10, "h10", "h9"),
		chainBlock(11, "h11a", "h10"),
		chainBlock(12, "h12a", "h11a"),
		chainBlock(13, "h13a", "h12a"),
	} {
		detector.RecordBlock(b)
	}

	ev, err := detector.CheckAncestor(context.Background(), chainBlock(14, "h14b", "h13b"))
	require.Error(t, err)
	assert.Nil(t, ev)
	assert.ErrorIs(t, err, ErrFetchBlock)
	assert.Equal(t, []string{"h13b"}, staleNode.calls,
		"the walk must stop at the first link it cannot verify")
}

// TestReorgDetector_FetcherReturnsWrongBlock_FailsLoudly proves the walk
// checks what came back against what it asked for. BlockFetcher is a
// public interface, and a returned block that isn't the one requested —
// wrong hash or right hash at the wrong height — must never be threaded
// into the chain.
func TestReorgDetector_FetcherReturnsWrongBlock_FailsLoudly(t *testing.T) {
	seed := func(f *fakeFetcher) *ReorgDetector {
		d := NewReorgDetector(f, 64)
		for _, b := range []*Block{
			chainBlock(10, "h10", "h9"),
			chainBlock(11, "h11a", "h10"),
			chainBlock(12, "h12a", "h11a"),
			chainBlock(13, "h13a", "h12a"),
		} {
			d.RecordBlock(b)
		}
		return d
	}

	t.Run("hash does not match the request", func(t *testing.T) {
		f := newFakeFetcher()
		f.hook = func(_ context.Context, _ string) (*Block, error) {
			return chainBlock(13, "h13-something-else", "h12b"), nil
		}
		ev, err := seed(f).CheckAncestor(context.Background(), chainBlock(14, "h14b", "h13b"))
		require.Error(t, err)
		assert.Nil(t, ev)
		assert.ErrorIs(t, err, ErrFetchBlock)
	})

	t.Run("right hash but impossible height", func(t *testing.T) {
		f := newFakeFetcher()
		f.hook = func(_ context.Context, hash string) (*Block, error) {
			return &Block{Number: 999, Hash: hash, ParentHash: "h12b"}, nil
		}
		ev, err := seed(f).CheckAncestor(context.Background(), chainBlock(14, "h14b", "h13b"))
		require.Error(t, err)
		assert.Nil(t, ev)
		assert.ErrorIs(t, err, ErrFetchBlock)
		assert.Contains(t, err.Error(), "999")
	})

	t.Run("nil block and nil error", func(t *testing.T) {
		f := newFakeFetcher()
		f.hook = func(_ context.Context, _ string) (*Block, error) { return nil, nil }
		require.NotPanics(t, func() {
			ev, err := seed(f).CheckAncestor(context.Background(), chainBlock(14, "h14b", "h13b"))
			require.Error(t, err)
			assert.Nil(t, ev)
			assert.ErrorIs(t, err, ErrFetchBlock)
		})
	})
}

// TestReorgDetector_RingHole_DoesNotOverOrphan covers the second review
// probe. The ring has a hole at height 10 (the record-on-gap policy leaves
// one behind), the true fork point is 11, and block 10 is unchanged on
// both chains. Walking *past* the hole would report height 9 and orphan
// block 10 — a height that was canonical on both forks and that nothing
// would re-ingest.
//
// The hole is bridged, not skipped: the ring entry at height 11 records
// what the old chain had at height 10 in its ParentHash, even though the
// block itself was never stored.
func TestReorgDetector_RingHole_DoesNotOverOrphan(t *testing.T) {
	fetcher := newFakeFetcher()
	detector := NewReorgDetector(fetcher, 64)
	for _, b := range []*Block{
		chainBlock(8, "h8", "h7"),
		chainBlock(9, "h9", "h8"),
		// height 10 is never recorded — the hole.
		chainBlock(11, "h11a", "h10"),
		chainBlock(12, "h12a", "h11a"),
	} {
		detector.RecordBlock(b)
	}
	_, hasHole := detector.knownBlocks[10]
	require.False(t, hasHole, "fixture precondition: the ring must have a hole at height 10")

	ev, err := detector.CheckAncestor(context.Background(), chainBlock(11, "h11b", "h10"))
	require.NoError(t, err)
	require.NotNil(t, ev)
	assert.Equal(t, uint64(10), ev.CommonAncestor,
		"block 10 is unchanged on both chains; orphaning it would destroy canonical data")
	assert.Equal(t, uint64(12), ev.OldTip)
	assert.Equal(t, 2, ev.Depth, "only heights 11 and 12 belonged to the abandoned fork")
	assert.Empty(t, fetcher.calls, "the ring's own parent links answer this without a round trip")
}

// TestReorgDetector_CannotDescendBelowRingHole_FailsLoudly is the other
// half of the hole story. When the fork point is genuinely *below* the
// hole, nothing tells us what the old chain had down there — absence of
// recorded data is not evidence of agreement — so the detector must refuse
// rather than keep walking until some lower height happens to match.
func TestReorgDetector_CannotDescendBelowRingHole_FailsLoudly(t *testing.T) {
	// The new fork replaced block 10 as well, so the true fork point is 9.
	fetcher := newFakeFetcher().add(chainBlock(10, "h10alt", "h9"))

	detector := NewReorgDetector(fetcher, 64)
	for _, b := range []*Block{
		chainBlock(8, "h8", "h7"),
		chainBlock(9, "h9", "h8"),
		// hole at 10
		chainBlock(11, "h11a", "h10"),
		chainBlock(12, "h12a", "h11a"),
	} {
		detector.RecordBlock(b)
	}

	ev, err := detector.CheckAncestor(context.Background(), chainBlock(11, "h11c", "h10alt"))
	require.Error(t, err)
	assert.Nil(t, ev)
	assert.ErrorIs(t, err, ErrNoCommonAncestor)
	assert.Contains(t, err.Error(), "height 10")
	assert.Empty(t, fetcher.calls,
		"the free ring step is checked before spending a round trip on the new fork")
}

// TestReorgDetector_NoCommonAncestor_ReturnsError proves that when a
// reorg's fork point lies outside the tracked window, CheckAncestor fails
// loudly instead of guessing — after genuinely walking every height it
// could.
func TestReorgDetector_NoCommonAncestor_ReturnsError(t *testing.T) {
	// A wholly separate fork, disagreeing at every height in the window.
	fetcher := newFakeFetcher().
		add(chainBlock(10, "h10f", "h9f")).
		add(chainBlock(9, "h9f", "h8f")).
		add(chainBlock(8, "h8f", "h7f")).
		add(chainBlock(7, "h7f", "h6f"))

	detector := NewReorgDetector(fetcher, 3) // small window keeps the test cheap
	for n := uint64(7); n <= 10; n++ {       // a lookback-3 ring retains 4 heights
		detector.RecordBlock(chainBlock(n, fmt.Sprintf("h%d", n), fmt.Sprintf("h%d", n-1)))
	}

	ev, err := detector.CheckAncestor(context.Background(), chainBlock(11, "h11f", "h10f"))
	require.Error(t, err)
	assert.Nil(t, ev)
	assert.ErrorIs(t, err, ErrNoCommonAncestor)
	assert.Contains(t, err.Error(), "lookback")
	assert.Equal(t, []string{"h10f", "h9f", "h8f", "h7f"}, fetcher.calls,
		"must have genuinely walked the fork across the whole window before giving up")
}

// TestReorgDetector_DefaultLookbackIs640Blocks pins the default window at its
// exact edge: a common ancestor 640 blocks below the tip is found, one block
// deeper is not.
func TestReorgDetector_DefaultLookbackIs640Blocks(t *testing.T) {
	const tip = 1000
	for _, tc := range []struct {
		depth    int
		resolves bool
	}{{640, true}, {641, false}} {
		t.Run(fmt.Sprintf("depth %d", tc.depth), func(t *testing.T) {
			ancestor := uint64(tip - tc.depth)
			fetcher := newFakeFetcher()
			detector := NewReorgDetector(fetcher, 0)
			for n := uint64(1); n <= tip; n++ {
				detector.RecordBlock(pipelineBlock(n))
			}
			head := addFork(fetcher, ancestor, tip+1)

			ev, err := detector.CheckAncestor(context.Background(), head)
			if !tc.resolves {
				assert.Nil(t, ev)
				assert.ErrorIs(t, err, ErrNoCommonAncestor)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, ev)
			assert.Equal(t, ancestor, ev.CommonAncestor)
			assert.Equal(t, tc.depth, ev.Depth)
		})
	}
}

// TestReorgDetector_CheckAncestor_SmallBlockNumbers_NoUnderflow proves the
// walk terminates safely when the chain is only one block deep — the case
// a naive `for n := b.Number-1; ...; n--` mishandles because n wraps past
// zero.
func TestReorgDetector_CheckAncestor_SmallBlockNumbers_NoUnderflow(t *testing.T) {
	fetcher := newFakeFetcher()
	detector := NewReorgDetector(fetcher, 64)
	detector.RecordBlock(chainBlock(0, "0xgenesis", ""))

	ev, err := detector.CheckAncestor(context.Background(), chainBlock(1, "0x1-new", "0xnot-genesis"))
	require.Error(t, err)
	assert.Nil(t, ev)
	assert.ErrorIs(t, err, ErrNoCommonAncestor)
	// Running out of chain is not the same as running out of lookback, and
	// the message must not claim the latter.
	assert.Contains(t, err.Error(), "genesis")
	assert.NotContains(t, err.Error(), "lookback")
}

// TestReorgDetector_ZeroValueFetchTimeoutIsSafe proves a ReorgDetector
// built as a struct literal rather than through NewReorgDetector still
// works. A zero fetchTimeout would mean context.WithTimeout(ctx, 0) — an
// already-expired deadline — and every fetch would fail instantly with
// DeadlineExceeded for no visible reason.
func TestReorgDetector_ZeroValueFetchTimeoutIsSafe(t *testing.T) {
	fetcher := newFakeFetcher().add(chainBlock(11, "0x11b", "0x10"))

	detector := &ReorgDetector{
		knownBlocks: map[uint64]*Block{},
		maxLookback: 64,
		fetcher:     fetcher,
		// fetchTimeout deliberately left at its zero value
	}
	detector.RecordBlock(chainBlock(10, "0x10", "0x9"))
	detector.RecordBlock(chainBlock(11, "0x11a", "0x10"))

	ev, err := detector.CheckAncestor(context.Background(), chainBlock(12, "0x12b", "0x11b"))
	require.NoError(t, err)
	require.NotNil(t, ev)
	assert.Equal(t, uint64(10), ev.CommonAncestor)
}

// TestReorgDetector_CleanExtension_NoReorg proves the ordinary case — a
// block whose parent hash matches what's recorded — reports no reorg and
// needs no fetch.
func TestReorgDetector_CleanExtension_NoReorg(t *testing.T) {
	fetcher := newFakeFetcher()
	detector := NewReorgDetector(fetcher, 64)
	detector.RecordBlock(chainBlock(10, "0x10", "0x9"))

	ev, err := detector.CheckAncestor(context.Background(), chainBlock(11, "0x11", "0x10"))
	require.NoError(t, err)
	assert.Nil(t, ev)
	assert.Empty(t, fetcher.calls)
}

// TestReorgDetector_FirstBlockEver_NoReorg proves "we have no history yet"
// isn't treated as a reorg, and isn't an error either.
func TestReorgDetector_FirstBlockEver_NoReorg(t *testing.T) {
	detector := NewReorgDetector(newFakeFetcher(), 64)

	ev, err := detector.CheckAncestor(context.Background(), chainBlock(500, "0x500", "0x499"))
	require.NoError(t, err)
	assert.Nil(t, ev)
}

// TestReorgDetector_ChainGap_IsAdvisorySentinelAndCannotWedge covers the
// third review probe. A gap must be (a) distinguishable from the fatal
// failures with errors.Is, and (b) transient for the block that raised it.
//
// The wedge it guards against is concrete: Task 6's sink returns any
// CheckAncestor error straight out of OnBlock, which stops the ingestor
// from recording the block as its new tip, so the very same block is
// re-delivered on the next head — forever, if the detector keeps raising
// the same error for it.
func TestReorgDetector_ChainGap_IsAdvisorySentinelAndCannotWedge(t *testing.T) {
	detector := NewReorgDetector(newFakeFetcher(), 64)
	detector.RecordBlock(chainBlock(10, "h10", "h9"))

	far := chainBlock(20, "h20", "h19")

	ev, err := detector.CheckAncestor(context.Background(), far)
	require.Error(t, err)
	assert.Nil(t, ev)
	assert.ErrorIs(t, err, ErrChainGap, "a gap is advisory and must be distinguishable from the fatal cases")
	assert.False(t, errors.Is(err, ErrNoCommonAncestor))
	assert.False(t, errors.Is(err, ErrFetchBlock))

	_, recorded := detector.knownBlocks[20]
	require.True(t, recorded, "the block must be recorded despite the error, or the ring never advances")

	// Re-delivering the very same block — exactly what an aborting caller
	// causes — must not raise the same error again.
	for i := 0; i < 3; i++ {
		ev, err := detector.CheckAncestor(context.Background(), far)
		require.NoErrorf(t, err, "redelivery %d re-raised the gap error; the caller would loop forever", i+1)
		assert.Nil(t, ev)
	}

	// And a genuine successor still proceeds cleanly.
	ev2, err2 := detector.CheckAncestor(context.Background(), chainBlock(21, "h21", "h20"))
	require.NoError(t, err2)
	assert.Nil(t, ev2)
}

// TestReorgDetector_AncestorWalk_RespectsContextCancellation proves the
// walk does not keep issuing round trips on a context the caller has
// already given up on.
func TestReorgDetector_AncestorWalk_RespectsContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	fetcher := newFakeFetcher()
	fetcher.hook = func(_ context.Context, hash string) (*Block, error) {
		cancel() // the caller gives up part-way through the walk
		return chainBlock(13, hash, "h12b"), nil
	}

	detector := NewReorgDetector(fetcher, 64)
	for _, b := range []*Block{
		chainBlock(10, "h10", "h9"),
		chainBlock(11, "h11a", "h10"),
		chainBlock(12, "h12a", "h11a"),
		chainBlock(13, "h13a", "h12a"),
	} {
		detector.RecordBlock(b)
	}

	ev, err := detector.CheckAncestor(ctx, chainBlock(14, "h14b", "h13b"))
	require.Error(t, err)
	assert.Nil(t, ev)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Len(t, fetcher.calls, 1, "the walk must stop as soon as the context is done")
}

// TestReorgDetector_AncestorWalk_AppliesPerFetchTimeout proves each fetch
// gets its own deadline rather than running unbounded on the caller's
// context: a lookback-deep walk is up to 640 sequential round trips, and an
// unresponsive node must not be able to hold the caller's head loop for
// all of them.
func TestReorgDetector_AncestorWalk_AppliesPerFetchTimeout(t *testing.T) {
	var sawDeadline bool
	fetcher := newFakeFetcher()
	fetcher.hook = func(ctx context.Context, hash string) (*Block, error) {
		_, sawDeadline = ctx.Deadline()
		return chainBlock(11, hash, "h10"), nil
	}

	detector := NewReorgDetector(fetcher, 64)
	detector.fetchTimeout = 50 * time.Millisecond
	detector.RecordBlock(chainBlock(10, "h10", "h9"))
	detector.RecordBlock(chainBlock(11, "h11a", "h10"))

	// b's parent (h11b) must be fetched to descend to height 10.
	_, err := detector.CheckAncestor(context.Background(), chainBlock(12, "h12b", "h11b"))
	require.NoError(t, err)
	assert.True(t, sawDeadline, "each fetch must carry its own deadline")
}

// TestReorgDetector_RecordBlock_EvictsOldEntries proves the ring stays
// bounded while retaining the tip's full lookback window inclusive.
func TestReorgDetector_RecordBlock_EvictsOldEntries(t *testing.T) {
	detector := NewReorgDetector(newFakeFetcher(), 3)
	for n := uint64(1); n <= 4; n++ {
		detector.RecordBlock(chainBlock(n, fmt.Sprintf("h%d", n), fmt.Sprintf("h%d", n-1)))
	}
	// tip=4 <= lookback(3): nothing old enough to evict yet.
	assert.Len(t, detector.knownBlocks, 4)

	detector.RecordBlock(chainBlock(5, "h5", "h4"))

	// tip=5, retains [tip-3, tip] = [2, 5]: block 1 is now evicted.
	assert.Len(t, detector.knownBlocks, 4)
	_, has1 := detector.knownBlocks[1]
	assert.False(t, has1, "block 1 fell outside the lookback window")
	_, has2 := detector.knownBlocks[2]
	assert.True(t, has2, "block 2 is exactly at the lookback boundary and must be retained")
	_, has5 := detector.knownBlocks[5]
	assert.True(t, has5)
}

// TestReorgDetector_RecordBlock_EvictsByRingMax_NotJustIncomingHeight
// proves eviction keys off the ring's own highest height, not whatever
// height the current call happens to record.
func TestReorgDetector_RecordBlock_EvictsByRingMax_NotJustIncomingHeight(t *testing.T) {
	detector := NewReorgDetector(newFakeFetcher(), 4)
	detector.RecordBlock(chainBlock(1000, "h1000", "h999"))

	for _, n := range []uint64{900, 800, 700, 600, 500} {
		detector.RecordBlock(chainBlock(n, fmt.Sprintf("h%d", n), fmt.Sprintf("h%d", n-1)))
	}

	assert.LessOrEqual(t, len(detector.knownBlocks), 5, // lookback(4)+1
		"eviction must key off the ring's max height (1000), not each call's own height")
	_, has500 := detector.knownBlocks[500]
	assert.False(t, has500)
}

// TestReorgDetector_CheckAncestor_UsesNowFuncForDetectedAt proves
// ReorgEvent.DetectedAt comes from the nowFunc seam.
func TestReorgDetector_CheckAncestor_UsesNowFuncForDetectedAt(t *testing.T) {
	fixed := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	original := nowFunc
	nowFunc = func() time.Time { return fixed }
	defer func() { nowFunc = original }()

	detector := NewReorgDetector(newFakeFetcher(), 64)
	detector.RecordBlock(chainBlock(10, "0x10", "0x9"))
	detector.RecordBlock(chainBlock(11, "0x11", "0x10"))

	ev, err := detector.CheckAncestor(context.Background(), chainBlock(11, "0xNEW11", "0x10"))
	require.NoError(t, err)
	require.NotNil(t, ev)
	assert.True(t, ev.DetectedAt.Equal(fixed), "DetectedAt must come from nowFunc")
}

// TestReorgDetector_HandleBlock_ZeroValueWhenNoReorg exercises the
// value-typed interface documented for this task.
func TestReorgDetector_HandleBlock_ZeroValueWhenNoReorg(t *testing.T) {
	detector := NewReorgDetector(newFakeFetcher(), 64)
	detector.RecordBlock(chainBlock(10, "0x10", "0x9"))

	ev, err := detector.HandleBlock(context.Background(), chainBlock(11, "0x11", "0x10"))
	require.NoError(t, err)
	assert.Equal(t, ReorgEvent{}, ev)
}

// TestReorgDetector_HandleBlock_ReturnsReorg proves HandleBlock surfaces a
// verified reorg too: block 12 arrives claiming a parent that disagrees
// with what's recorded at height 11, and the walk fetches that parent to
// establish height 10 as the point both chains still agree on.
func TestReorgDetector_HandleBlock_ReturnsReorg(t *testing.T) {
	fetcher := newFakeFetcher().add(chainBlock(11, "0x11b", "0x10"))

	detector := NewReorgDetector(fetcher, 64)
	detector.RecordBlock(chainBlock(10, "0x10", "0x9"))
	detector.RecordBlock(chainBlock(11, "0x11a", "0x10"))

	ev, err := detector.HandleBlock(context.Background(), chainBlock(12, "0x12b", "0x11b"))
	require.NoError(t, err)
	assert.Equal(t, uint64(11), ev.OldTip)
	assert.Equal(t, uint64(10), ev.CommonAncestor)
	assert.Equal(t, 1, ev.Depth)
	assert.Equal(t, []string{"0x11b"}, fetcher.calls)
}
