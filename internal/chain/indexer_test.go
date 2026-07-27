package chain

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file drive Indexer.Run itself — the real assembled
// application loop — rather than re-implementing its body.
//
// That distinction is the point. Every other crash-recovery test calls
// Resume, SeedCursor and processBlock by hand, which is a faithful
// description of what Run does today and would keep passing if Run stopped
// doing it. Shipped wiring that only a hand-written copy of itself
// exercises is precisely where this project has already found a bug.

// runIndexer starts ix.Run in the background and returns a stop function
// that cancels it and waits for the loop to return context.Canceled.
func runIndexer(t *testing.T, ix *Indexer) (context.Context, func()) {
	t.Helper()
	ix.Ingestor.reconnectDelay = time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ix.Run(ctx) }()

	return ctx, func() {
		cancel()
		select {
		case err := <-done:
			assert.ErrorIs(t, err, context.Canceled, "Run must return once its context is cancelled")
		case <-time.After(2 * time.Second):
			t.Fatal("Run did not return after context cancel")
		}
	}
}

// TestIndexer_Run_ResumesFromRecordedHistoryAndBackfills drives the whole
// startup path — Resume, then SeedCursor, then the head loop — against a
// store that already holds five blocks.
//
// The seeding is what makes the first head after a restart backfill
// instead of being treated as the beginning of history. Drop it and the
// ingestor's cursor stays at 0, its gap check is suppressed entirely, and
// heights 6 and 7 are skipped in silence: the head at 8 lands on top of a
// two-block hole that no later head will ever look back at.
func TestIndexer_Run_ResumesFromRecordedHistoryAndBackfills(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	client := newFakeRPCClient()

	first := newIndexerOn(t, s, client, fetcher)
	ingestCanonical(t, first, client, 5)

	// Heights 6 and 7 were mined while the process was down; 8 is the first
	// head the restarted indexer sees.
	for n := uint64(6); n <= 8; n++ {
		b := pipelineBlock(n)
		client.addBlock(b)
		client.setLogs(n, swapLogFor(b, 0))
	}

	second := newIndexerOn(t, s, client, fetcher)
	_, stop := runIndexer(t, second)
	defer stop()

	client.blocksCh <- pipelineBlock(8)

	require.Eventually(t, func() bool {
		return countRows(t, s, "SELECT count(*) FROM blocks") == 8
	}, 5*time.Second, 10*time.Millisecond, "Run must resume at 5 and backfill 6, 7 before the head at 8")

	assert.Equal(t, canonicalHash(6), blockHashAt(t, s, 6))
	assert.Equal(t, canonicalHash(7), blockHashAt(t, s, 7))
	assert.Equal(t, canonicalHash(8), blockHashAt(t, s, 8))
	assert.Equal(t, 0, nonLinkingPairs(t, s))
	assert.Equal(t, 8, countRows(t, s, "SELECT count(*) FROM swap_events WHERE status = 'canonical'"))
	assert.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'rollback'"),
		"an ordinary resume with no hole rolls nothing back")
	assert.NoError(t, second.Pipeline.Halted())
}

// TestIndexer_Run_ColdStartTakesTheFirstHeadAsTheStart covers the other
// branch of Run's resume guard. With nothing recorded there is no resume
// point, so the cursor is deliberately left at zero and the first head
// becomes the start of history — rather than the indexer trying to
// backfill every block behind it back to genesis.
func TestIndexer_Run_ColdStartTakesTheFirstHeadAsTheStart(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	client := newFakeRPCClient()

	head := pipelineBlock(100)
	client.addBlock(head)
	client.setLogs(100, swapLogFor(head, 0))

	ix := newIndexerOn(t, s, client, fetcher)
	_, stop := runIndexer(t, ix)
	defer stop()

	client.blocksCh <- head

	require.Eventually(t, func() bool {
		return countRows(t, s, "SELECT count(*) FROM blocks") == 1
	}, 5*time.Second, 10*time.Millisecond)

	// Give the loop a moment to do something wrong before asserting it
	// didn't: nothing below the first head may be fetched.
	assert.Equal(t, canonicalHash(100), blockHashAt(t, s, 100))
	assert.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM blocks WHERE block_number < 100"))
	assert.NoError(t, ix.Pipeline.Halted())
}

// TestIndexer_Run_RestoresContiguityBeforeFollowingTheChain is the
// end-to-end form of Critical 1, driven through the shipped entry point
// rather than through Resume by hand.
//
// A committed reorg leaves 1,2,3,_,5b. Run must clear what sits above the
// hole before it follows the chain again, or the re-ingested height 5 hits
// AppendBlock's ON CONFLICT (block_number) DO NOTHING and the abandoned
// fork's block stays wedged in the recorded chain permanently.
func TestIndexer_Run_RestoresContiguityBeforeFollowingTheChain(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()
	client := newFakeRPCClient()

	first := newIndexerOn(t, s, client, fetcher)
	ingestCanonical(t, first, client, 5)

	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	fetcher.add(fork4)
	client.addBlock(fork5)
	client.setLogs(5, swapLogFor(fork5, 0))
	require.NoError(t, first.Ingestor.processBlock(ctx, fork5))
	require.Equal(t, fork5.Hash, blockHashAt(t, s, 5))

	// --- crash. The fork loses and the original chain extends to 6.
	for n := uint64(4); n <= 6; n++ {
		b := pipelineBlock(n)
		client.addBlock(b)
		client.setLogs(n, swapLogFor(b, 0))
	}

	second := newIndexerOn(t, s, client, fetcher)
	_, stop := runIndexer(t, second)
	defer stop()

	client.blocksCh <- pipelineBlock(6)

	require.Eventually(t, func() bool {
		return blockHashAt(t, s, 6) == canonicalHash(6)
	}, 5*time.Second, 10*time.Millisecond)

	assert.Equal(t, 0, nonLinkingPairs(t, s), "Run must not leave two forks spliced together")
	assert.Equal(t, canonicalHash(5), blockHashAt(t, s, 5))
	assert.Equal(t, "orphaned", swapStatusFor(t, s, fork5.Hash))
	assert.NoError(t, second.Pipeline.Halted())
}
