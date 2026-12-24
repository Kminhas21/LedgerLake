package chain

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"miniedge/blockchain/internal/metrics"
	"miniedge/blockchain/internal/store"
)

// -----------------------------------------------------------------------
// fakeTagFetcher: test double for TagFetcher
// -----------------------------------------------------------------------

// fakeTagFetcher is a test double for TagFetcher. It never dials a real
// node, so ConfidencePromoter's tests need no live Base RPC endpoint. It
// can be configured per-tag to return either a block or an error (proving
// the "fail loudly, no fallback" contract), and it counts calls so a test
// can prove the promotion loop keeps polling after a failure rather than
// giving up.
type fakeTagFetcher struct {
	mu       sync.Mutex
	byTag    map[BlockTag]*Block
	byNumber map[uint64]*Block
	errByTag map[BlockTag]error
	calls    map[BlockTag]int
}

func newFakeTagFetcher() *fakeTagFetcher {
	return &fakeTagFetcher{
		byTag:    map[BlockTag]*Block{},
		byNumber: map[uint64]*Block{},
		errByTag: map[BlockTag]error{},
		calls:    map[BlockTag]int{},
	}
}

// set configures tag to resolve to the canonical block at the given height,
// clearing any error previously configured for it.
func (f *fakeTagFetcher) set(tag BlockTag, number uint64) *fakeTagFetcher {
	return f.setBlock(tag, pipelineBlock(number))
}

// setBlock is set for a block on any fork.
func (f *fakeTagFetcher) setBlock(tag BlockTag, b *Block) *fakeTagFetcher {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.byTag[tag] = b
	delete(f.errByTag, tag)
	return f
}

// serve makes the node's chain hold blocks, by number.
func (f *fakeTagFetcher) serve(blocks ...*Block) *fakeTagFetcher {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, b := range blocks {
		f.byNumber[b.Number] = b
	}
	return f
}

func (f *fakeTagFetcher) BlockByNumber(ctx context.Context, n uint64) (*Block, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, ok := f.byNumber[n]
	if !ok {
		return nil, fmt.Errorf("fakeTagFetcher: no block %d", n)
	}
	return b, nil
}

// setErr configures tag to fail with err until the next call to set.
func (f *fakeTagFetcher) setErr(tag BlockTag, err error) *fakeTagFetcher {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.errByTag[tag] = err
	return f
}

func (f *fakeTagFetcher) BlockByTag(ctx context.Context, tag BlockTag) (*Block, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls[tag]++
	if err, ok := f.errByTag[tag]; ok {
		return nil, err
	}
	b, ok := f.byTag[tag]
	if !ok {
		return nil, fmt.Errorf("fakeTagFetcher: no block configured for tag %q", tag)
	}
	return b, nil
}

func (f *fakeTagFetcher) callCount(tag BlockTag) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[tag]
}

// -----------------------------------------------------------------------
// Seeding + reading helpers
// -----------------------------------------------------------------------

// seedCanonicalChain writes canonical blocks [from, to], one swap event
// each, using the same pipelineBlock fixture shape pipeline_test.go's own
// tests build (0xh<n>, parented on 0xh<n-1>).
func seedCanonicalChain(t *testing.T, s *store.Store, from, to uint64) {
	t.Helper()
	require.NoError(t, s.WithTx(context.Background(), func(tx *sql.Tx) error {
		for n := from; n <= to; n++ {
			if err := store.AppendBlock(context.Background(), tx, toStoreBlock(pipelineBlock(n))); err != nil {
				return err
			}
			e := &store.SwapEvent{
				BlockNumber:    n,
				BlockHash:      canonicalHash(n),
				ParentHash:     canonicalHash(n - 1),
				BlockTimestamp: time.Unix(1700000000+int64(n), 0).UTC(),
				LogIndex:       0,
				TxHash:         fmt.Sprintf("0xtx%d", n),
				Pool:           testPoolAddr,
				Sender:         "0x0000000000000000000000000000000000000001",
				Amount0:        "1000000",
				Amount1:        "2000000",
				SqrtPX96:       "1771595571142957102971870855",
				Tick:           -5,
				Liquidity:      "1000000000",
			}
			if _, _, err := store.AppendSwapEvent(context.Background(), tx, e); err != nil {
				return err
			}
		}
		return nil
	}))
}

// confidenceOf reads a table's confidence column directly for one height,
// bypassing everything under test.
func confidenceOf(t *testing.T, s *store.Store, table string, n uint64) string {
	t.Helper()
	var c string
	err := s.DB.QueryRowContext(context.Background(),
		"SELECT confidence FROM "+table+" WHERE block_number = $1", n).Scan(&c)
	require.NoError(t, err)
	return c
}

// -----------------------------------------------------------------------
// ConfidencePromoter.RunPromotion
// -----------------------------------------------------------------------

// TestConfidencePromoter_RunPromotion_AdvancesTiersFromTheFetchedTags is
// the end-to-end wiring proof: the promoter asks its TagFetcher for both
// tags and drives store.PromoteConfidence from exactly what came back, and
// records both heights on the metrics it was given.
func TestConfidencePromoter_RunPromotion_AdvancesTiersFromTheFetchedTags(t *testing.T) {
	_, _, s := newTestPipeline(t, 64)
	seedCanonicalChain(t, s, 1, 6)

	fetcher := newFakeTagFetcher().set(SafeTag, 4).set(FinalizedTag, 2)
	m := metrics.NewIndexerMetrics(prometheus.NewRegistry())
	p := NewConfidencePromoter(s, fetcher, testLogger())
	p.SetMetrics(m)

	require.NoError(t, p.RunPromotion(context.Background()))

	assert.Equal(t, "finalized", confidenceOf(t, s, "blocks", 2))
	assert.Equal(t, "safe", confidenceOf(t, s, "blocks", 4))
	assert.Equal(t, "unsafe", confidenceOf(t, s, "blocks", 6))
	assert.Equal(t, "finalized", confidenceOf(t, s, "swap_events", 2))
	assert.Equal(t, "safe", confidenceOf(t, s, "swap_events", 4))
	assert.Equal(t, "unsafe", confidenceOf(t, s, "swap_events", 6))

	assert.Equal(t, float64(4), testutil.ToFloat64(m.ConfidenceSafeHeight))
	assert.Equal(t, float64(2), testutil.ToFloat64(m.ConfidenceFinalizedHeight))
}

// TestConfidencePromoter_TagUnsupportedFailsLoudlyWithoutPromoting is the
// direct test for this task's design ruling: a tag the node cannot answer
// must fail the whole pass, never fall back to a confirmation-count
// heuristic or to promoting against whichever tag DID resolve. The safe
// tag here resolves successfully; only finalized fails — if RunPromotion
// silently proceeded on the safe tag alone, height 1 would come back
// 'safe' instead of 'unsafe'.
func TestConfidencePromoter_TagUnsupportedFailsLoudlyWithoutPromoting(t *testing.T) {
	_, _, s := newTestPipeline(t, 64)
	seedCanonicalChain(t, s, 1, 3)

	fetcher := newFakeTagFetcher().set(SafeTag, 3).setErr(FinalizedTag, ErrTagUnsupported)
	p := NewConfidencePromoter(s, fetcher, testLogger())

	err := p.RunPromotion(context.Background())
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrTagUnsupported, "the tag-unsupported sentinel must survive wrapping so a caller can errors.Is it")

	assert.Equal(t, "unsafe", confidenceOf(t, s, "blocks", 1), "no promotion at all must happen this pass, not even against the tag that resolved")
	assert.Equal(t, "unsafe", confidenceOf(t, s, "swap_events", 1))
}

// The bug this guards against: the stored tip 5 lost its fork while the indexer
// was offline and the node has finalized 5b. Promoting by height alone made the
// losing block finalized, so the reorg was refused and every restart halted.
func TestConfidencePromoter_OfflineReorgRecoversOnRestart(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()
	client := newFakeRPCClient()
	ingestCanonical(t, newIndexerOn(t, s, client, fetcher), client, 5)

	fork5 := forkBlock(5, canonicalHash(4))
	fork6 := forkBlock(6, fork5.Hash)
	fork7 := forkBlock(7, fork6.Hash)
	serveFork(client, fetcher, fork5, fork6, fork7)
	for _, tc := range []struct {
		name string
		tag  *Block
	}{
		{"finalized at the stored tip", fork5},
		{"finalized past the stored tip", fork6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := newFakeTagFetcher().setBlock(SafeTag, tc.tag).setBlock(FinalizedTag, tc.tag).serve(fork5, fork6)
			require.NoError(t, NewConfidencePromoter(s, node, testLogger()).RunPromotion(ctx))
			assert.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM blocks WHERE confidence <> 'unsafe'"))
			assert.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM swap_events WHERE confidence <> 'unsafe'"))
		})
	}

	restarted := newIndexerOn(t, s, client, fetcher)
	resumeAt, _, err := restarted.Pipeline.Resume(ctx)
	require.NoError(t, err)
	restarted.Ingestor.SeedCursor(resumeAt)
	require.NoError(t, restarted.Ingestor.processBlock(ctx, fork6))
	require.NoError(t, restarted.Ingestor.processBlock(ctx, fork7))
	require.NoError(t, restarted.Pipeline.Halted())
	assert.Equal(t, fork5.Hash, blockHashAt(t, s, 5))

	node := newFakeTagFetcher().setBlock(SafeTag, fork6).setBlock(FinalizedTag, fork5)
	require.NoError(t, NewConfidencePromoter(s, node, testLogger()).RunPromotion(ctx))
	for n, want := range map[uint64]string{1: "finalized", 5: "finalized", 6: "safe", 7: "unsafe"} {
		assert.Equal(t, want, confidenceOf(t, s, "blocks", n), "height %d", n)
	}
	assert.Equal(t, 5, countRows(t, s, "SELECT count(*) FROM swap_events WHERE confidence = 'finalized' AND status = 'canonical'"))
	assert.Equal(t, "orphaned", swapStatusFor(t, s, canonicalHash(5)))
}

// While the indexer is behind the tags, everything it holds is promoted once
// the node confirms the block at the stored tip.
func TestConfidencePromoter_TagsAheadOfTheStoreAnchorAtTheStoredTip(t *testing.T) {
	_, _, s := newTestPipeline(t, 64)
	seedCanonicalChain(t, s, 1, 3)
	node := newFakeTagFetcher().set(SafeTag, 9).set(FinalizedTag, 8).serve(pipelineBlock(3))

	require.NoError(t, NewConfidencePromoter(s, node, testLogger()).RunPromotion(context.Background()))

	assert.Equal(t, 3, countRows(t, s, "SELECT count(*) FROM blocks WHERE confidence = 'finalized'"))
	assert.Equal(t, 3, countRows(t, s, "SELECT count(*) FROM swap_events WHERE confidence = 'finalized'"))
}

func TestConfidencePromoter_EmptyStorePromotesNothing(t *testing.T) {
	_, _, s := newTestPipeline(t, 64)
	node := newFakeTagFetcher().set(SafeTag, 9).set(FinalizedTag, 8)

	require.NoError(t, NewConfidencePromoter(s, node, testLogger()).RunPromotion(context.Background()))
}

// levelsOf returns a logger and the levels at which msg was logged through it.
func levelsOf(msg string) (*slog.Logger, *[]slog.Level) {
	var levels []slog.Level
	return slog.New(&onRecordHandler{msg: msg, fn: func(r slog.Record) { levels = append(levels, r.Level) }}), &levels
}

// Blocks that no parent hash leads to can never be promoted from above, so every
// pass has to say so for as long as they are there.
func TestConfidencePromoter_WarnsWhilePromotionStopsAboveUnfinalizedBlocks(t *testing.T) {
	_, _, s := newTestPipeline(t, 64)
	seedCanonicalChain(t, s, 1, 6)
	ctx := context.Background()
	logger, levels := levelsOf("confidence promotion stopped at a block that does not link to the one below; older blocks stay unfinalized")
	node := newFakeTagFetcher().set(SafeTag, 4).set(FinalizedTag, 3)
	p := NewConfidencePromoter(s, node, logger)

	require.NoError(t, p.RunPromotion(ctx))
	require.Empty(t, *levels, "a linked history is not worth a warning")

	_, err := s.DB.ExecContext(ctx, "UPDATE blocks SET parent_hash = '0xother' WHERE block_number = 5")
	require.NoError(t, err)
	node.set(SafeTag, 6).set(FinalizedTag, 5)
	require.NoError(t, p.RunPromotion(ctx))
	node.set(FinalizedTag, 6)
	require.NoError(t, p.RunPromotion(ctx))

	assert.Equal(t, []slog.Level{slog.LevelWarn, slog.LevelWarn}, *levels)
	assert.Equal(t, "safe", confidenceOf(t, s, "blocks", 4))
	assert.Equal(t, "finalized", confidenceOf(t, s, "blocks", 6))
}

// A fresh database starts above the node's tags, so skipping is normal until a
// tier has been anchored for the first time.
func TestConfidencePromoter_SkippedTierIsAWarningOnlyAfterTheFirstAnchor(t *testing.T) {
	_, _, s := newTestPipeline(t, 64)
	seedCanonicalChain(t, s, 5, 8)
	ctx := context.Background()
	logger, levels := levelsOf("confidence promotion skipped: the store does not hold the node's block")
	node := newFakeTagFetcher().set(SafeTag, 4).set(FinalizedTag, 3)
	p := NewConfidencePromoter(s, node, logger)

	require.NoError(t, p.RunPromotion(ctx))
	assert.Equal(t, []slog.Level{slog.LevelInfo, slog.LevelInfo}, *levels)

	*levels = nil
	node.set(SafeTag, 6).set(FinalizedTag, 5)
	require.NoError(t, p.RunPromotion(ctx))
	assert.Empty(t, *levels)

	node.setBlock(SafeTag, forkBlock(7, canonicalHash(6)))
	require.NoError(t, p.RunPromotion(ctx))
	assert.Equal(t, []slog.Level{slog.LevelWarn}, *levels)
}

// On a fresh database the safe tier anchors long before the finalized one, which
// is still below the stored history and so still expected to be skipped.
func TestConfidencePromoter_SafeAnchoringDoesNotMakeASkippedFinalizedTierAWarning(t *testing.T) {
	_, _, s := newTestPipeline(t, 64)
	seedCanonicalChain(t, s, 5, 8)
	ctx := context.Background()
	logger, levels := levelsOf("confidence promotion skipped: the store does not hold the node's block")
	p := NewConfidencePromoter(s, newFakeTagFetcher().set(SafeTag, 6).set(FinalizedTag, 3), logger)

	require.NoError(t, p.RunPromotion(ctx))
	require.NoError(t, p.RunPromotion(ctx))
	assert.Equal(t, []slog.Level{slog.LevelInfo, slog.LevelInfo}, *levels)
}

// -----------------------------------------------------------------------
// ConfidencePromoter.Run
// -----------------------------------------------------------------------

// TestConfidencePromoter_Run_FailedPassDoesNotHaltLaterRetries proves the
// promotion loop survives a failing pass: it neither stops ticking nor
// corrupts state, and a later tick succeeds once the fetcher recovers —
// which could only happen if Run kept calling RunPromotion through the
// failures rather than exiting on the first one. It also proves clean
// shutdown: Run returns once ctx is cancelled.
func TestConfidencePromoter_Run_FailedPassDoesNotHaltLaterRetries(t *testing.T) {
	_, _, s := newTestPipeline(t, 64)
	seedCanonicalChain(t, s, 1, 2)

	fetcher := newFakeTagFetcher().
		set(SafeTag, 2).
		setErr(FinalizedTag, errors.New("rpc: connection reset"))
	p := NewConfidencePromoter(s, fetcher, testLogger())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		p.Run(ctx, 20*time.Millisecond)
		close(done)
	}()

	// Give a few ticks a chance to run and fail; nothing must be promoted
	// while the finalized tag keeps erroring.
	require.Eventually(t, func() bool {
		return fetcher.callCount(FinalizedTag) >= 3
	}, 2*time.Second, 10*time.Millisecond, "the loop must keep retrying through failures, not stop after the first")
	assert.Equal(t, "unsafe", confidenceOf(t, s, "blocks", 1), "a failing pass must never leave partial or corrupt state")

	// Recover the tag. The next tick must succeed — proof the earlier
	// failures never wedged the loop.
	fetcher.set(FinalizedTag, 1)
	require.Eventually(t, func() bool {
		return confidenceOf(t, s, "blocks", 1) == "finalized"
	}, 2*time.Second, 10*time.Millisecond, "promotion must succeed once the tag resolves")

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after its context was cancelled — not a clean shutdown")
	}
}
