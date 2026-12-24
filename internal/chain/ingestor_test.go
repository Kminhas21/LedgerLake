package chain

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"miniedge/blockchain/internal/metrics"
)

// fakeRPCClient is a test double for RPCClient. It never dials a real
// node, so tests using it need no live Base RPC endpoint and no network
// access — everything about what "the chain" looks like is set up by the
// test itself.
type fakeRPCClient struct {
	mu sync.Mutex

	chainID    uint64
	chainIDErr error

	subscribeErr error
	subscribes   atomic.Int32
	blocksCh     chan *Block
	subErrCh     chan error

	blocksByNumber map[uint64]*Block
	logsByBlock    map[uint64][]Log
	logsErr        error
	strayLogs      []Log // returned for any hash, like a confused backend
}

func newFakeRPCClient() *fakeRPCClient {
	return &fakeRPCClient{
		chainID:        BaseMainnetChainID,
		blocksCh:       make(chan *Block, 16),
		subErrCh:       make(chan error, 1),
		blocksByNumber: map[uint64]*Block{},
		logsByBlock:    map[uint64][]Log{},
	}
}

func (f *fakeRPCClient) ChainID(ctx context.Context) (uint64, error) {
	return f.chainID, f.chainIDErr
}

func (f *fakeRPCClient) SubscribeNewHeads(ctx context.Context) (*HeadSubscription, error) {
	f.subscribes.Add(1)
	if f.subscribeErr != nil {
		return nil, f.subscribeErr
	}
	return &HeadSubscription{Blocks: f.blocksCh, errCh: f.subErrCh}, nil
}

func (f *fakeRPCClient) BlockByNumber(ctx context.Context, n uint64) (*Block, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, ok := f.blocksByNumber[n]
	if !ok {
		return nil, fmt.Errorf("fakeRPCClient: no block %d", n)
	}
	return b, nil
}

func (f *fakeRPCClient) Logs(ctx context.Context, blockHash, addr string) ([]Log, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.logsErr != nil {
		return nil, f.logsErr
	}
	out := append([]Log(nil), f.strayLogs...)
	for _, logs := range f.logsByBlock {
		for _, l := range logs {
			if l.BlockHash == blockHash {
				out = append(out, l)
			}
		}
	}
	return out, nil
}

func (f *fakeRPCClient) addBlock(b *Block) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.blocksByNumber[b.Number] = b
}

func (f *fakeRPCClient) addLog(blockNumber uint64, l Log) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.logsByBlock[blockNumber] = append(f.logsByBlock[blockNumber], l)
}

// removeBlock makes the fake node stop serving any block at a height,
// modelling a node that has dropped the block it used to have there and
// not yet caught up with the fork that replaced it — the normal state of
// at least some peers in the moments after a reorg.
func (f *fakeRPCClient) removeBlock(n uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.blocksByNumber, n)
}

// setLogs replaces everything the fake node reports at a height, which is
// what a node does after a reorg: eth_getLogs answers for whichever block
// is canonical there now, not for the one that used to be.
func (f *fakeRPCClient) setLogs(blockNumber uint64, logs ...Log) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.logsByBlock[blockNumber] = logs
}

// fakeSink is a test double for EventSink that records every call it
// receives so tests can assert on ordering and content without a real
// Postgres-backed sink.
type fakeSink struct {
	mu     sync.Mutex
	blocks []*Block
	logs   []Log
	reorgs []ReorgEvent

	onBlockErr error
}

func (f *fakeSink) OnBlock(ctx context.Context, b *Block, logs []Log) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.onBlockErr != nil {
		return f.onBlockErr
	}
	f.blocks = append(f.blocks, b)
	f.logs = append(f.logs, logs...)
	return nil
}

func (f *fakeSink) OnReorg(ctx context.Context, ev ReorgEvent) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reorgs = append(f.reorgs, ev)
	return nil
}

func (f *fakeSink) snapshot() (blocks []*Block, logs []Log, reorgs []ReorgEvent) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*Block{}, f.blocks...), append([]Log{}, f.logs...), append([]ReorgEvent{}, f.reorgs...)
}

func testLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

// TestIngestor_VerifyChainID_Mismatch is the required "no live node
// needed" test for the chain-id fail-fast check: it proves Run refuses to
// start against a node reporting the wrong chain id, with a clear error,
// instead of silently ingesting from the wrong network.
func TestIngestor_VerifyChainID_Mismatch(t *testing.T) {
	client := newFakeRPCClient()
	client.chainID = 1 // Ethereum mainnet, not Base
	sink := &fakeSink{}
	ing := NewIngestor(client, sink, "0xpool", testLogger())

	err := ing.verifyChainID(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "8453")
	assert.Contains(t, err.Error(), "1")
}

func TestIngestor_VerifyChainID_Match(t *testing.T) {
	client := newFakeRPCClient()
	client.chainID = BaseMainnetChainID
	sink := &fakeSink{}
	ing := NewIngestor(client, sink, "0xpool", testLogger())

	err := ing.verifyChainID(context.Background())
	assert.NoError(t, err)
}

func TestIngestor_VerifyChainID_RPCError(t *testing.T) {
	client := newFakeRPCClient()
	client.chainIDErr = errors.New("connection refused")
	sink := &fakeSink{}
	ing := NewIngestor(client, sink, "0xpool", testLogger())

	err := ing.verifyChainID(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "connection refused")
}

// TestIngestor_Run_FailsFastOnWrongChain drives Run() itself (not just the
// verifyChainID helper) to prove the check actually gates startup: it must
// return before ever calling SubscribeNewHeads.
func TestIngestor_Run_FailsFastOnWrongChain(t *testing.T) {
	client := newFakeRPCClient()
	client.chainID = 999999
	client.subscribeErr = errors.New("should never be called")
	sink := &fakeSink{}
	ing := NewIngestor(client, sink, "0xpool", testLogger())

	err := ing.Run(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "999999")
	assert.NotContains(t, err.Error(), "should never be called")
}

// TestIngestor_ProcessBlock_DispatchesBlockAndLogs proves a single block
// with one matching log is fed to the sink in order: OnBlock then OnLog.
func TestIngestor_ProcessBlock_DispatchesBlockAndLogs(t *testing.T) {
	client := newFakeRPCClient()
	sink := &fakeSink{}
	ing := NewIngestor(client, sink, "0xpool", testLogger())

	b := &Block{Number: 10, Hash: "0xb10", ParentHash: "0xb9", Timestamp: time.Now()}
	client.addLog(10, Log{BlockNumber: 10, BlockHash: "0xb10", LogIndex: 0})

	err := ing.processBlock(context.Background(), b)
	require.NoError(t, err)

	blocks, logs, reorgs := sink.snapshot()
	require.Len(t, blocks, 1)
	assert.Equal(t, uint64(10), blocks[0].Number)
	require.Len(t, logs, 1)
	assert.Equal(t, uint64(10), logs[0].BlockNumber)
	assert.Empty(t, reorgs)
}

// TestIngestor_ProcessBlock_BackfillsGap proves that when a new head
// arrives more than one block past the last one processed, the ingestor
// fetches and dispatches every block in between before dispatching the
// new head itself — this is what makes reconnects safe: whatever was
// mined while the WebSocket was down still gets ingested, in order,
// instead of leaving a silent hole in block_number.
//
// It also asserts zero reorg events: this exact scenario (a contiguous
// chain, just delivered with a gap) previously triggered a spurious
// OnReorg, because the reorg check compared the arriving head's
// ParentHash against the last block *dispatched before the gap* instead
// of against its true immediate predecessor. That regression must be
// caught here, not just by a reviewer reading the diff.
func TestIngestor_ProcessBlock_BackfillsGap(t *testing.T) {
	client := newFakeRPCClient()
	sink := &fakeSink{}
	ing := NewIngestor(client, sink, "0xpool", testLogger())

	b5 := &Block{Number: 5, Hash: "0xb5", ParentHash: "0xb4", Timestamp: time.Now()}
	require.NoError(t, ing.processBlock(context.Background(), b5))

	// Simulate blocks 6 and 7 having been mined while disconnected: block
	// 8 arrives next over the (new) subscription, so 6 and 7 are a gap.
	// The chain is perfectly contiguous — 8's parent is 7, 7's parent is
	// 6, 6's parent is 5 — so no reorg occurred.
	client.addBlock(&Block{Number: 6, Hash: "0xb6", ParentHash: "0xb5", Timestamp: time.Now()})
	client.addBlock(&Block{Number: 7, Hash: "0xb7", ParentHash: "0xb6", Timestamp: time.Now()})
	b8 := &Block{Number: 8, Hash: "0xb8", ParentHash: "0xb7", Timestamp: time.Now()}

	require.NoError(t, ing.processBlock(context.Background(), b8))

	blocks, _, reorgs := sink.snapshot()
	require.Len(t, blocks, 4)
	assert.Equal(t, []uint64{5, 6, 7, 8}, []uint64{
		blocks[0].Number, blocks[1].Number, blocks[2].Number, blocks[3].Number,
	})
	assert.Empty(t, reorgs, "a contiguous, gap-backfilled sequence must not report a reorg")
}

// TestIngestor_ProcessBlock_ForkedTipStillDispatchesInOrder covers the
// scenario that used to prove the ingestor's own reorg check: a gap, then
// a head whose parent isn't the block just backfilled below it.
//
// What the ingestor owes the sink here has changed. It used to report a
// ReorgEvent of its own with CommonAncestor hardcoded to NewTip-1 and
// Depth to 1, which under-orphans every fork deeper than one block; that
// check is retired (see ReorgEvent's doc comment) and reorg detection now
// belongs to Pipeline, which runs each dispatched block through
// ReorgDetector. So this test asserts what the ingestor is still
// responsible for — delivering 5, 6, 7 and 8 to the sink in ascending
// order, which is precisely what the detector needs to find the fork — and
// that it invents no reorg event of its own.
//
// The fixture is physically realizable: 0xb8-fork's parent 0xb7-fork is a
// real block at height 7 on the competing chain, itself parented on the
// unchanged 0xb6.
func TestIngestor_ProcessBlock_ForkedTipStillDispatchesInOrder(t *testing.T) {
	client := newFakeRPCClient()
	sink := &fakeSink{}
	ing := NewIngestor(client, sink, "0xpool", testLogger())

	b5 := &Block{Number: 5, Hash: "0xb5", ParentHash: "0xb4", Timestamp: time.Now()}
	require.NoError(t, ing.processBlock(context.Background(), b5))

	client.addBlock(&Block{Number: 6, Hash: "0xb6", ParentHash: "0xb5", Timestamp: time.Now()})
	client.addBlock(&Block{Number: 7, Hash: "0xb7", ParentHash: "0xb6", Timestamp: time.Now()})
	// Block 8 arrives on a chain that forked at height 7: its parent is
	// 0xb7-fork, not the 0xb7 the backfill just delivered.
	b8 := &Block{Number: 8, Hash: "0xb8-fork", ParentHash: "0xb7-fork", Timestamp: time.Now()}

	require.NoError(t, ing.processBlock(context.Background(), b8))

	blocks, _, reorgs := sink.snapshot()
	require.Len(t, blocks, 4) // 5, 6, 7 backfilled + 8 dispatched
	assert.Equal(t, []uint64{5, 6, 7, 8}, []uint64{
		blocks[0].Number, blocks[1].Number, blocks[2].Number, blocks[3].Number,
	})
	assert.Equal(t, "0xb8-fork", blocks[3].Hash)
	assert.Empty(t, reorgs, "reorg detection belongs to the sink now; the ingestor must not guess at one")
}

// TestIngestor_ProcessBlock_NeverGuessesAtReorgs is the direct regression
// test for the retirement. A head whose parent is not the previously
// dispatched block is exactly the condition the old tip-only check fired
// on, and firing it produced a ReorgEvent claiming Depth 1 whatever the
// truth was. The ingestor has no way to know the real depth from a
// newHeads subscription, so it must report nothing at all rather than
// something wrong.
func TestIngestor_ProcessBlock_NeverGuessesAtReorgs(t *testing.T) {
	client := newFakeRPCClient()
	sink := &fakeSink{}
	ing := NewIngestor(client, sink, "0xpool", testLogger())

	b10 := &Block{Number: 10, Hash: "0xb10", ParentHash: "0xb9", Timestamp: time.Now()}
	require.NoError(t, ing.processBlock(context.Background(), b10))

	// Block 11 arrives on a chain that forked at height 10.
	b11 := &Block{Number: 11, Hash: "0xb11-fork", ParentHash: "0xb10-fork", Timestamp: time.Now()}
	require.NoError(t, ing.processBlock(context.Background(), b11))

	blocks, _, reorgs := sink.snapshot()
	require.Len(t, blocks, 2, "both heads still reach the sink, which is what lets it resolve the fork")
	assert.Empty(t, reorgs)
}

// TestIngestor_RewindTo_OnlyEverMovesBackwards proves the rewind cursor
// cannot be used to skip heights. A rewind exists to re-fetch blocks a
// reorg emptied out, so a target at or above where the ingestor already
// is has nothing to re-fetch — and honouring it would silently drop every
// block in between, which is the exact failure mode backfilling exists to
// prevent. When two reorgs resolve before the next head, the deeper one
// wins.
func TestIngestor_RewindTo_OnlyEverMovesBackwards(t *testing.T) {
	client := newFakeRPCClient()
	sink := &fakeSink{}
	ing := NewIngestor(client, sink, "0xpool", testLogger())

	for n := uint64(1); n <= 5; n++ {
		client.addBlock(&Block{Number: n, Hash: fmt.Sprintf("0xb%d", n), ParentHash: fmt.Sprintf("0xb%d", n-1)})
	}
	require.NoError(t, ing.processBlock(context.Background(), &Block{Number: 5, Hash: "0xb5", ParentHash: "0xb4"}))

	ing.RewindTo(4)
	ing.RewindTo(2) // deeper: this one must win
	ing.RewindTo(9) // forwards: must be ignored

	require.NoError(t, ing.processBlock(context.Background(), &Block{Number: 6, Hash: "0xb6", ParentHash: "0xb5"}))

	blocks, _, _ := sink.snapshot()
	var got []uint64
	for _, b := range blocks {
		got = append(got, b.Number)
	}
	assert.Equal(t, []uint64{5, 3, 4, 5, 6}, got,
		"the backfill must restart just above the deepest rewind target")

	// The rewind is consumed once: the next head backfills from the tip
	// again, not from block 2 forever.
	require.NoError(t, ing.processBlock(context.Background(), &Block{Number: 7, Hash: "0xb7", ParentHash: "0xb6"}))
	blocks, _, _ = sink.snapshot()
	assert.Equal(t, uint64(7), blocks[len(blocks)-1].Number)
	assert.Len(t, blocks, 6, "no second backfill; the rewind was already applied")
}

// TestIngestor_SeedCursor_MakesAFreshIngestorBackfill proves the startup
// path a restart depends on. RewindTo cannot do this job: it only ever
// moves the cursor backwards, and a freshly built Ingestor's cursor is 0,
// so every target is "forwards" and nothing is ever set — leaving the
// backfill suppressed entirely and every height between the resume point
// and the first head silently skipped.
func TestIngestor_SeedCursor_MakesAFreshIngestorBackfill(t *testing.T) {
	client := newFakeRPCClient()
	sink := &fakeSink{}
	ing := NewIngestor(client, sink, "0xpool", testLogger())

	for n := uint64(1); n <= 10; n++ {
		client.addBlock(&Block{Number: n, Hash: fmt.Sprintf("0xb%d", n), ParentHash: fmt.Sprintf("0xb%d", n-1)})
	}

	// What Pipeline.Resume reported: everything up to 5 is already stored.
	ing.SeedCursor(5)
	require.NoError(t, ing.processBlock(context.Background(), &Block{Number: 10, Hash: "0xb10", ParentHash: "0xb9"}))

	blocks, _, _ := sink.snapshot()
	var got []uint64
	for _, b := range blocks {
		got = append(got, b.Number)
	}
	assert.Equal(t, []uint64{6, 7, 8, 9, 10}, got,
		"a seeded cursor must backfill the gap between the resume point and the first head")
}

// TestIngestor_RewindSurvivesAFailedBackfill is the regression for a
// silently skipped range. The rewind used to be cleared before the
// backfill ran, so a single failed fetch threw the request away: the next
// head backfilled from the cursor instead, and the heights the reorg
// emptied were never fetched again — with no error ever raised a second
// time to reveal it.
//
// A node that cannot yet serve a height on the new fork is the normal
// condition immediately after a reorg, so this is the expected path, not
// an edge case.
func TestIngestor_RewindSurvivesAFailedBackfill(t *testing.T) {
	client := newFakeRPCClient()
	sink := &fakeSink{}
	ing := NewIngestor(client, sink, "0xpool", testLogger())

	for n := uint64(1); n <= 11; n++ {
		client.addBlock(&Block{Number: n, Hash: fmt.Sprintf("0xb%d", n), ParentHash: fmt.Sprintf("0xb%d", n-1)})
	}
	ing.SeedCursor(5)
	ing.RewindTo(3)

	// The node cannot serve height 4 yet, so the backfill fails partway.
	client.removeBlock(4)
	require.Error(t, ing.processBlock(context.Background(), &Block{Number: 10, Hash: "0xb10", ParentHash: "0xb9"}))

	blocks, _, _ := sink.snapshot()
	require.Empty(t, blocks, "nothing was dispatched, so nothing may be treated as ingested")

	// The node catches up. The next head must still honour the rewind.
	client.addBlock(&Block{Number: 4, Hash: "0xb4", ParentHash: "0xb3"})
	require.NoError(t, ing.processBlock(context.Background(), &Block{Number: 11, Hash: "0xb11", ParentHash: "0xb10"}))

	blocks, _, _ = sink.snapshot()
	var got []uint64
	for _, b := range blocks {
		got = append(got, b.Number)
	}
	assert.Equal(t, []uint64{4, 5, 6, 7, 8, 9, 10, 11}, got,
		"the rewind must survive the failed attempt; height 4 must not be skipped")
}

// TestIngestor_RewindSurvivesAFailedHeadDispatch covers the backfill-free
// path into the same loss.
//
// When the head is exactly one past the cursor there is no gap, so the
// backfill loop never runs and the head dispatch is the only work in the
// call. It can still fail — and the rewind was taken at the top of
// processBlock, so without restoring it there too the request is gone: the
// next head resumes from the cursor and every height the rewind asked for
// is never re-fetched. Same silent-loss class as a reorg discarding its own
// rewind, reached without a backfill being involved at all.
func TestIngestor_RewindSurvivesAFailedHeadDispatch(t *testing.T) {
	client := newFakeRPCClient()
	sink := &fakeSink{}
	ing := NewIngestor(client, sink, "0xpool", testLogger())

	for n := uint64(1); n <= 10; n++ {
		client.addBlock(&Block{Number: n, Hash: fmt.Sprintf("0xb%d", n), ParentHash: fmt.Sprintf("0xb%d", n-1)})
	}
	ing.SeedCursor(9)
	ing.RewindTo(3)

	// Head 4: from is 3, so 4 is not more than one past it and no backfill
	// runs. The dispatch is the whole call, and it fails.
	sink.onBlockErr = errors.New("connection reset by peer")
	require.Error(t, ing.processBlock(context.Background(),
		&Block{Number: 4, Hash: "0xb4", ParentHash: "0xb3"}))

	blocks, _, _ := sink.snapshot()
	require.Empty(t, blocks, "nothing landed, so nothing may be treated as ingested")

	// The next head must still honour the rewind rather than resuming from
	// the cursor and stepping over heights 4 through 9.
	sink.onBlockErr = nil
	require.NoError(t, ing.processBlock(context.Background(),
		&Block{Number: 10, Hash: "0xb10", ParentHash: "0xb9"}))

	blocks, _, _ = sink.snapshot()
	var got []uint64
	for _, b := range blocks {
		got = append(got, b.Number)
	}
	assert.Equal(t, []uint64{4, 5, 6, 7, 8, 9, 10}, got,
		"a rewind taken by a call that then failed must be put back, whether or not it backfilled")
}

// rewindingSink asks the ingestor to rewind while a dispatch is in flight,
// which is what the real Pipeline does: it resolves a reorg inside OnBlock
// and the WatchReorgs hook calls RewindTo before that call returns.
type rewindingSink struct {
	*fakeSink
	ing *Ingestor
	// rewindAt is the height whose dispatch triggers RewindTo(rewindTo).
	rewindAt uint64
	rewindTo uint64
}

func (s *rewindingSink) OnBlock(ctx context.Context, b *Block, logs []Log) error {
	if err := s.fakeSink.OnBlock(ctx, b, logs); err != nil {
		return err
	}
	if b.Number == s.rewindAt {
		s.ing.RewindTo(s.rewindTo)
	}
	return nil
}

// TestIngestor_RestoringARewindKeepsTheDeeperTarget pins why the restore
// goes back through RewindTo instead of assigning the fields.
//
// Both things can happen in one call: the backfill takes a pending rewind,
// one of its dispatches resolves a reorg and asks for a deeper one, and
// then a later height fails. Putting the taken request back by assignment
// would overwrite the deeper target with the shallower one that was already
// being served — and the heights between them would never be re-fetched,
// with nothing erroring again to say so. RewindTo keeps whichever reaches
// further back, which is the only safe direction.
func TestIngestor_RestoringARewindKeepsTheDeeperTarget(t *testing.T) {
	client := newFakeRPCClient()
	base := &fakeSink{}
	ing := NewIngestor(client, nil, "0xpool", testLogger())
	// The sink needs the ingestor to call back into, so it is wired after
	// construction — exactly how WatchReorgs -> RewindTo is wired in
	// NewIndexer.
	sink := &rewindingSink{fakeSink: base, ing: ing, rewindAt: 8, rewindTo: 2}
	ing.sink = sink

	for n := uint64(1); n <= 13; n++ {
		client.addBlock(&Block{Number: n, Hash: fmt.Sprintf("0xb%d", n), ParentHash: fmt.Sprintf("0xb%d", n-1)})
	}
	ing.SeedCursor(10)
	ing.RewindTo(7)

	// Head 12 backfills from 8. Height 8's dispatch asks to rewind to 2;
	// height 9 is then unavailable, so the call fails partway.
	client.removeBlock(9)
	require.Error(t, ing.processBlock(context.Background(),
		&Block{Number: 12, Hash: "0xb12", ParentHash: "0xb11"}))

	// The node catches up. The next head must honour the deeper target.
	client.addBlock(&Block{Number: 9, Hash: "0xb9", ParentHash: "0xb8"})
	require.NoError(t, ing.processBlock(context.Background(),
		&Block{Number: 13, Hash: "0xb13", ParentHash: "0xb12"}))

	blocks, _, _ := base.snapshot()
	var got []uint64
	for _, b := range blocks {
		got = append(got, b.Number)
	}
	require.NotEmpty(t, got)
	assert.Equal(t, uint64(8), got[0], "the first call backfilled from the original target")
	assert.Equal(t, []uint64{8, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13}, got,
		"the restore must not overwrite the deeper rewind requested mid-backfill")
}

// TestIngestor_DispatchFailure_DoesNotAdvanceTheCursor proves a height
// whose data did not land is not recorded as ingested. The cursor is what
// tells the next head whether a height still needs work, so advancing it
// past a failed write is how swaps get lost with nothing ever failing
// again — the missing rows become indistinguishable from a block that
// genuinely had none.
func TestIngestor_DispatchFailure_DoesNotAdvanceTheCursor(t *testing.T) {
	client := newFakeRPCClient()
	sink := &fakeSink{}
	ing := NewIngestor(client, sink, "0xpool", testLogger())

	for n := uint64(1); n <= 8; n++ {
		client.addBlock(&Block{Number: n, Hash: fmt.Sprintf("0xb%d", n), ParentHash: fmt.Sprintf("0xb%d", n-1)})
	}
	ing.SeedCursor(5)

	sink.onBlockErr = errors.New("connection reset by peer")
	require.Error(t, ing.processBlock(context.Background(), &Block{Number: 6, Hash: "0xb6", ParentHash: "0xb5"}))

	// The write failed, so the next head has to cover height 6 again.
	sink.onBlockErr = nil
	require.NoError(t, ing.processBlock(context.Background(), &Block{Number: 8, Hash: "0xb8", ParentHash: "0xb7"}))

	blocks, _, _ := sink.snapshot()
	var got []uint64
	for _, b := range blocks {
		got = append(got, b.Number)
	}
	assert.Equal(t, []uint64{6, 7, 8}, got, "the failed height must be retried, not skipped")
}

// failOnceAtBlockSink wraps a fakeSink to fail OnBlock exactly once, the
// first time it is called for a specific block number, and succeed on
// every other call (including a later retry of that same block). It models
// a transient failure partway through a large backfill -- exactly the
// production incident's shape, minus the "forever" part backoff now fixes.
type failOnceAtBlockSink struct {
	*fakeSink
	failAt uint64
	failed bool
}

func (s *failOnceAtBlockSink) OnBlock(ctx context.Context, b *Block, logs []Log) error {
	if !s.failed && b.Number == s.failAt {
		s.failed = true
		return errors.New("connection reset by peer")
	}
	return s.fakeSink.OnBlock(ctx, b, logs)
}

// TestIngestor_BackfillProgressSurvivesAMidRunFailure is the direct
// regression test for the second cause of the 2026-08-12 production
// incident ("backfill restarts from scratch on every head"): it drives a
// real Ingestor through a backfill that fails partway, then proves the
// *next* attempt resumes exactly where the failure happened instead of
// re-fetching or re-delivering the blocks that already succeeded.
//
// This exercises the real component (Ingestor.processBlock, via the same
// fakeRPCClient/fakeSink doubles every other test in this file uses), not
// a unit test of some extracted helper -- deleting the per-block cursor
// advance inside dispatchBlock (i.lastBlock = b.Number, called once per
// successful height even mid-backfill) is exactly what this test exists to
// catch, and it would: the second processBlock call below would then
// re-deliver 1..14 to the sink instead of resuming at 15.
func TestIngestor_BackfillProgressSurvivesAMidRunFailure(t *testing.T) {
	client := newFakeRPCClient()
	base := &fakeSink{}
	sink := &failOnceAtBlockSink{fakeSink: base, failAt: 15}
	ing := NewIngestor(client, sink, "0xpool", testLogger())

	for n := uint64(1); n <= 20; n++ {
		client.addBlock(&Block{Number: n, Hash: fmt.Sprintf("0xb%d", n), ParentHash: fmt.Sprintf("0xb%d", n-1)})
	}

	// Block 1 establishes the cursor with an ordinary, gap-free dispatch
	// (from == 0 is the documented cold-start case: the very first block
	// never triggers a backfill, see processBlock's doc comment). This is
	// what makes the head below a genuine 19-block gap rather than another
	// cold start.
	require.NoError(t, ing.processBlock(context.Background(), &Block{Number: 1, Hash: "0xb1", ParentHash: "0xb0"}))

	// Head 21 arrives next: the 2..20 gap is backfilled inside this one
	// call, and it fails at block 15.
	head := &Block{Number: 21, Hash: "0xb21", ParentHash: "0xb20"}
	err := ing.processBlock(context.Background(), head)
	require.Error(t, err)

	blocks, _, _ := base.snapshot()
	var got []uint64
	for _, b := range blocks {
		got = append(got, b.Number)
	}
	require.Equal(t, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14}, got,
		"block 1 plus 2..14 must have already reached the sink before the failure at 15")

	// The node/network recovers (failOnceAtBlockSink only fails once). The
	// next head must resume the gap starting at 15, not restart from 2 --
	// re-delivering 2..14 here would reproduce the exact defect this test
	// exists to prevent.
	err = ing.processBlock(context.Background(), head)
	require.NoError(t, err)

	blocks, _, _ = base.snapshot()
	got = nil
	for _, b := range blocks {
		got = append(got, b.Number)
	}
	want := []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21}
	assert.Equal(t, want, got,
		"resume must start at 15 and never repeat 2..14 -- a restart-from-scratch backfill would deliver 2..14 twice")
}

// TestIngestor_ConsecutiveFailures_TracksStallAndRecovery drives processBlock
// directly (the same pattern TestIngestor_ProcessBlock_SetsIngestionLagGauge
// uses for IngestionLag) to prove the stall metric actually moves: it
// climbs on each repeated failure and drops back to zero the instant a head
// succeeds, rather than sitting at a value that never changes regardless of
// whether the indexer is making progress.
func TestIngestor_ConsecutiveFailures_TracksStallAndRecovery(t *testing.T) {
	client := newFakeRPCClient()
	sink := &fakeSink{}
	ing := NewIngestor(client, sink, "0xpool", testLogger())
	reg := prometheus.NewRegistry()
	m := metrics.NewIndexerMetrics(reg)
	ing.SetMetrics(m)

	head := &Block{Number: 1, Hash: "0xb1", ParentHash: "0xgenesis"}

	assert.Equal(t, float64(0), testutil.ToFloat64(m.ConsecutiveFailures), "a fresh ingestor must start at the healthy baseline")

	sink.onBlockErr = errors.New("429 too many requests")
	require.Error(t, ing.processBlock(context.Background(), head))
	assert.Equal(t, float64(1), testutil.ToFloat64(m.ConsecutiveFailures))

	require.Error(t, ing.processBlock(context.Background(), head))
	assert.Equal(t, float64(2), testutil.ToFloat64(m.ConsecutiveFailures),
		"must keep climbing across repeated failures -- this is the exact shape of the 2026-08-12 incident, four days of the same head failing")

	require.Error(t, ing.processBlock(context.Background(), head))
	assert.Equal(t, float64(3), testutil.ToFloat64(m.ConsecutiveFailures))

	sink.onBlockErr = nil
	require.NoError(t, ing.processBlock(context.Background(), head))
	assert.Equal(t, float64(0), testutil.ToFloat64(m.ConsecutiveFailures),
		"must reset to zero the instant a head succeeds, not merely stop climbing")
}

// newAlways429Server starts an httptest server that answers every request
// with HTTP 429, modelling a PERSISTENT outage rather than a blip that
// clears within a retry budget -- the case the blind-spot below depends on.
func newAlways429Server(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":"rate limited"}`))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestIngestor_ConsecutiveFailures_MovesDuringAPersistentOutageThroughTheRealRetryPath
// is the fix for round 1's finding: ConsecutiveFailures is written from
// processBlock's own return path, and retry.go's first version had no
// attempt limit, so a single retryable RPC call that never self-cleared
// would hold processBlock inside that one call for the outage's entire
// duration -- during which the gauge stayed frozen and no per-head ERROR
// log ever fired, because processBlock never returned. This is the
// specific gap TestIngestor_ConsecutiveFailures_TracksStallAndRecovery
// above cannot see: it drives failures through sink.onBlockErr, which sits
// entirely above internal/chain/retry.go in the call stack.
//
// This test drives a REAL *Client -- not fakeRPCClient -- wired to an
// httptest server that always answers 429, so dispatchBlock's real
// i.client.Logs call goes through the real retrier.do. It reproduces the
// reviewer's own repro methodology (a real Client against an always-429
// server) and extends it across two calls to prove the fix, not just the
// bug: the gauge must move on the FIRST call (proving the call returns
// instead of hanging) and again on a SECOND call against the still-ongoing
// outage (proving visibility is restored for the outage's duration, not
// just its opening moment).
func TestIngestor_ConsecutiveFailures_MovesDuringAPersistentOutageThroughTheRealRetryPath(t *testing.T) {
	srv := newAlways429Server(t)

	httpClient, err := ethclient.DialContext(context.Background(), srv.URL)
	require.NoError(t, err)
	t.Cleanup(httpClient.Close)

	// A small, fast budget -- this test asserts the CALL is bounded, not
	// that it uses the production-scale delays TestClient_BlockByNumber_*
	// already covers.
	client := &Client{http: httpClient, retry: retrier{
		base: time.Millisecond, capAt: 5 * time.Millisecond, maxAttempts: 3,
		jitter: func(d time.Duration) time.Duration { return d }, sleep: ctxSleep,
	}}

	sink := &fakeSink{}
	ing := NewIngestor(client, sink, "0xpool", testLogger())
	reg := prometheus.NewRegistry()
	m := metrics.NewIndexerMetrics(reg)
	ing.SetMetrics(m)

	head := &Block{Number: 1, Hash: "0xb1", ParentHash: "0xb0", Timestamp: time.Now()}

	// Call 1: dispatchBlock's i.client.Logs call retries against the
	// always-429 server, exhausts its bounded budget, and processBlock
	// must return -- not block for the outage's real duration, which in
	// production could be minutes or hours.
	start := time.Now()
	err = ing.processBlock(context.Background(), head)
	elapsed := time.Since(start)
	require.Error(t, err, "a persistent 429 must eventually surface as an error, not succeed")
	assert.Less(t, elapsed, 2*time.Second,
		"processBlock must return within its bounded retry budget, not block for the outage's duration (took %s)", elapsed)
	assert.Equal(t, float64(1), testutil.ToFloat64(m.ConsecutiveFailures),
		"the stall gauge must move the instant this call returns -- an unbounded internal retry left it frozen for the whole outage")

	// Call 2: the outage is STILL ongoing -- nothing about the server
	// changed. The gauge must keep moving on every subsequent call, not
	// only the first, proving visibility is restored for the life of a
	// persistent outage rather than a one-time reading.
	err = ing.processBlock(context.Background(), head)
	require.Error(t, err)
	assert.Equal(t, float64(2), testutil.ToFloat64(m.ConsecutiveFailures),
		"must keep moving on a second call against the same still-failing endpoint")
}

// TestIngestionLag_ComputesBlocksBehindHead drives the pure helper directly
// across its documented special cases: a cold start (last == 0) must read
// as no lag rather than a spurious spike to whatever height the chain is
// at, catching up or a duplicate delivery (head <= last) must read zero,
// and — the case that makes 0 the ordinary healthy reading rather than a
// value only seen "between gaps" — an everyday next head (head == last+1)
// must also read zero, since head itself is backlog this very call is
// about to process, not blocks still waiting behind it. Only a head
// arriving more than one block past the cursor produces a non-zero
// reading, and it is exactly the count of blocks strictly between them.
func TestIngestionLag_ComputesBlocksBehindHead(t *testing.T) {
	cases := []struct {
		name       string
		last, head uint64
		want       int
	}{
		{"cold start reports no lag, not head blocks of it", 0, 1_000_000, 0},
		{"caught up (duplicate delivery of the current head)", 10, 10, 0},
		{"duplicate delivery (head behind last)", 10, 9, 0},
		{"ordinary next head: the healthy, steady-state reading", 10, 11, 0},
		{"one block missed", 10, 12, 1},
		{"genuine lag", 10, 15, 4},
		{"large gap after a long disconnect", 100, 164, 63},
	}
	for _, tc := range cases {
		assert.Equalf(t, tc.want, ingestionLag(tc.last, tc.head), tc.name)
	}
}

type hookSink struct {
	*fakeSink
	hook func(*Block)
}

func (s *hookSink) OnBlock(ctx context.Context, b *Block, logs []Log) error {
	s.hook(b)
	return s.fakeSink.OnBlock(ctx, b, logs)
}

// TestIngestor_ProcessBlock_SetsIngestionLagGauge drives processBlock (not
// just the pure helper above) to prove the wiring: the gauge reflects how many
// blocks are still pending *ahead of* the newest head -- so while a head
// arriving after a real gap is backfilled it reports the width of the gap
// excluding the head itself, and both the very first head (a cold start)
// and every ordinary, ungapped head afterward report the healthy baseline
// of 0 -- not "0 only sometimes, 1 the rest of the time", which is what an
// earlier version of this metric produced by counting the head itself as
// lag.
func TestIngestor_ProcessBlock_SetsIngestionLagGauge(t *testing.T) {
	client := newFakeRPCClient()
	sink := &fakeSink{}
	ing := NewIngestor(client, sink, "0xpool", testLogger())
	reg := prometheus.NewRegistry()
	m := metrics.NewIndexerMetrics(reg)
	ing.SetMetrics(m)

	require.NoError(t, ing.processBlock(context.Background(),
		&Block{Number: 1, Hash: "0xb1", ParentHash: "0xgenesis", Timestamp: time.Now()}))
	assert.Equal(t, float64(0), testutil.ToFloat64(m.IngestionLag),
		"the very first head this process has ever seen is a cold start, not lag")

	for n := uint64(2); n <= 9; n++ {
		client.addBlock(&Block{Number: n, Hash: fmt.Sprintf("0xb%d", n), ParentHash: fmt.Sprintf("0xb%d", n-1)})
	}
	var atFirstDispatch float64
	ing.sink = &hookSink{fakeSink: sink, hook: func(b *Block) {
		if b.Number == 2 {
			atFirstDispatch = testutil.ToFloat64(m.IngestionLag)
		}
	}}
	// The cursor sits at 1; head 10 arrives directly (an 8-block gap --
	// heights 2..9 -- the normal aftermath of a dropped WebSocket
	// subscription; head 10 itself is not counted as part of the gap).
	require.NoError(t, ing.processBlock(context.Background(),
		&Block{Number: 10, Hash: "0xb10", ParentHash: "0xb9", Timestamp: time.Now()}))
	assert.Equal(t, float64(8), atFirstDispatch, "the whole gap is pending when the backfill starts")
	assert.Equal(t, float64(0), testutil.ToFloat64(m.IngestionLag), "and none of it once the backfill is done")

	// The backfill above already caught the cursor up to 10 (dispatchBlock
	// advances i.lastBlock as it goes), so the very next, ordinary head --
	// one past the cursor, no gap -- must report the same healthy 0 the
	// very first head did, not a stale nonzero value left over from the
	// last call and not a permanent "1" baseline.
	client.addBlock(&Block{Number: 11, Hash: "0xb11", ParentHash: "0xb10"})
	require.NoError(t, ing.processBlock(context.Background(),
		&Block{Number: 11, Hash: "0xb11", ParentHash: "0xb10", Timestamp: time.Now()}))
	assert.Equal(t, float64(0), testutil.ToFloat64(m.IngestionLag),
		"once caught up, an ordinary next head must read the same 0 baseline, not a stale gap or a permanent 1")
}

// TestIngestor_ProcessBlock_NoReorgOnFirstBlock proves the very first
// block the ingestor ever sees is dispatched plainly, with no reorg
// reported.
func TestIngestor_ProcessBlock_NoReorgOnFirstBlock(t *testing.T) {
	client := newFakeRPCClient()
	sink := &fakeSink{}
	ing := NewIngestor(client, sink, "0xpool", testLogger())

	b := &Block{Number: 1, Hash: "0xb1", ParentHash: "0xgenesis", Timestamp: time.Now()}
	require.NoError(t, ing.processBlock(context.Background(), b))

	_, _, reorgs := sink.snapshot()
	assert.Empty(t, reorgs)
}

// TestIngestor_Run_StopsOnContextCancel drives the full Run loop (subscribe
// -> receive blocks -> dispatch) end to end against the fake client, then
// cancels the context and checks Run returns ctx.Err() instead of hanging
// or returning nil.
func TestIngestor_Run_StopsOnContextCancel(t *testing.T) {
	client := newFakeRPCClient()
	sink := &fakeSink{}
	ing := NewIngestor(client, sink, "0xpool", testLogger())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ing.Run(ctx) }()

	client.blocksCh <- &Block{Number: 1, Hash: "0xb1", ParentHash: "0xgenesis", Timestamp: time.Now()}

	require.Eventually(t, func() bool {
		blocks, _, _ := sink.snapshot()
		return len(blocks) == 1
	}, time.Second, 5*time.Millisecond)

	cancel()

	select {
	case err := <-done:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("Run did not return after context cancel")
	}
}

// TestIngestor_Run_StopsWhenTheSinkHalts proves a halted sink actually
// stops the indexer. Halting means the index can no longer be proven
// consistent, so every subsequent write is refused — and Run's whole
// design is to survive failures by retrying, which here would mean
// spinning forever, logging an error per head and indexing nothing.
// Returning hands the decision to whoever supervises the process, which is
// the entire point of halting.
func TestIngestor_Run_StopsWhenTheSinkHalts(t *testing.T) {
	client := newFakeRPCClient()
	sink := &fakeSink{onBlockErr: fmt.Errorf("%w: fork deeper than the lookback window", ErrPipelineHalted)}
	ing := NewIngestor(client, sink, "0xpool", testLogger())
	ing.reconnectDelay = time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- ing.Run(ctx) }()

	client.blocksCh <- &Block{Number: 1, Hash: "0xb1", ParentHash: "0xb0", Timestamp: time.Now()}

	select {
	case err := <-done:
		assert.ErrorIs(t, err, ErrPipelineHalted)
	case <-time.After(2 * time.Second):
		t.Fatal("Run kept retrying after the sink halted")
	}
}

// TestIngestor_Run_ReconnectsOnSubscriptionError proves that when the
// subscription's error channel delivers an error, Run doesn't give up: it
// retries (subscribing again) instead of returning. We prove this by
// making SubscribeNewHeads fail exactly once, then succeed, and checking
// Run is still alive and processing blocks afterward.
func TestIngestor_Run_ReconnectsOnSubscriptionError(t *testing.T) {
	client := newFakeRPCClient()
	sink := &fakeSink{}
	ing := NewIngestor(client, sink, "0xpool", testLogger())
	ing.reconnectDelay = time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- ing.Run(ctx) }()

	// Immediately kill the first subscription.
	client.subErrCh <- errors.New("connection dropped")
	require.Eventually(t, func() bool { return client.subscribes.Load() == 2 }, time.Second, time.Millisecond)

	// After reconnecting, the ingestor should still be receiving blocks
	// on the same fake channel (SubscribeNewHeads returns a fresh
	// HeadSubscription wrapping the same blocksCh/subErrCh each call).
	require.Eventually(t, func() bool {
		select {
		case client.blocksCh <- &Block{Number: 1, Hash: "0xb1", ParentHash: "0xgenesis", Timestamp: time.Now()}:
			return true
		default:
			return false
		}
	}, time.Second, 5*time.Millisecond)

	require.Eventually(t, func() bool {
		blocks, _, _ := sink.snapshot()
		return len(blocks) == 1
	}, time.Second, 5*time.Millisecond)

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not return after context cancel")
	}
}

// A log that is not this block's (or that the node has dropped) must not reach
// the sink, and must leave the height pending for the next head.
func TestIngestor_RejectsForeignAndRemovedLogs(t *testing.T) {
	for name, stray := range map[string]Log{
		"other block": {BlockNumber: 11, BlockHash: "0xb11-other"},
		"removed":     {BlockNumber: 11, BlockHash: "0xb11", Removed: true},
	} {
		t.Run(name, func(t *testing.T) {
			client := newFakeRPCClient()
			sink := &fakeSink{}
			ing := NewIngestor(client, sink, "0xpool", testLogger())
			ing.SeedCursor(10)
			b11 := &Block{Number: 11, Hash: "0xb11", ParentHash: "0xb10"}
			client.addBlock(b11)
			client.strayLogs = []Log{stray}

			err := ing.processBlock(context.Background(), b11)
			require.Error(t, err)
			assert.NotErrorIs(t, err, ErrPipelineHalted)
			blocks, logs, _ := sink.snapshot()
			assert.Empty(t, blocks)
			assert.Empty(t, logs)

			client.strayLogs = nil
			require.NoError(t, ing.processBlock(context.Background(), &Block{Number: 12, Hash: "0xb12", ParentHash: "0xb11"}))
			blocks, _, _ = sink.snapshot()
			require.Len(t, blocks, 2, "the cursor must not have advanced past 11")
			assert.Equal(t, uint64(11), blocks[0].Number)
		})
	}
}

// runIngestor runs ing until the test ends.
func runIngestor(t *testing.T, ing *Ingestor) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = ing.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
}

func TestIngestor_Run_ResubscribesWhenHeadsStop(t *testing.T) {
	client := newFakeRPCClient()
	ing := NewIngestor(client, &fakeSink{}, "0xpool", testLogger())
	ing.headTimeout, ing.reconnectDelay = 50*time.Millisecond, time.Millisecond
	runIngestor(t, ing)

	assert.Eventually(t, func() bool { return client.subscribes.Load() >= 2 }, 2*time.Second, 10*time.Millisecond)
}

type slowSink struct {
	fakeSink
	delay time.Duration
}

func (s *slowSink) OnBlock(ctx context.Context, b *Block, logs []Log) error {
	time.Sleep(s.delay)
	return s.fakeSink.OnBlock(ctx, b, logs)
}

// The timeout measures silence from the node, not our own processing time.
func TestIngestor_Run_ProcessingTimeIsNotIdleTime(t *testing.T) {
	client := newFakeRPCClient()
	sink := &slowSink{delay: 500 * time.Millisecond}
	ing := NewIngestor(client, sink, "0xpool", testLogger())
	ing.headTimeout, ing.reconnectDelay = 300*time.Millisecond, time.Millisecond
	client.blocksCh <- &Block{Number: 10, Hash: "0xb10", ParentHash: "0xb9"}
	runIngestor(t, ing)

	require.Eventually(t, func() bool { b, _, _ := sink.snapshot(); return len(b) == 1 }, 2*time.Second, 5*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	assert.Equal(t, int32(1), client.subscribes.Load())
}

func TestIngestor_Run_RecordsWhenTheLastHeadArrived(t *testing.T) {
	client := newFakeRPCClient()
	ing := NewIngestor(client, &fakeSink{}, "0xpool", testLogger())
	m := metrics.NewIndexerMetrics(prometheus.NewRegistry())
	ing.SetMetrics(m)
	before := float64(time.Now().Unix())
	client.blocksCh <- &Block{Number: 10, Hash: "0xb10", ParentHash: "0xb9"}
	runIngestor(t, ing)

	assert.Eventually(t, func() bool { return testutil.ToFloat64(m.LastHeadTimestamp) >= before }, 2*time.Second, 5*time.Millisecond)
}

// A silent node also ignores eth_unsubscribe, which go-ethereum waits 10s for.
func TestIngestor_Run_ShutdownDoesNotWaitForASilentNode(t *testing.T) {
	ws, err := rpc.DialWebsocket(context.Background(), silentWS(t, true), "")
	require.NoError(t, err)
	defer ws.Close()
	client := &subscribeOnly{fakeRPCClient: newFakeRPCClient(), client: &Client{ws: ws}}
	ing := NewIngestor(client, &fakeSink{}, "0xpool", testLogger())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ing.Run(ctx) }()
	require.Eventually(t, func() bool { return client.subscribes.Load() == 1 }, 2*time.Second, 5*time.Millisecond)
	time.Sleep(100 * time.Millisecond) // let the subscribe reply land
	cancel()

	select {
	case err := <-done:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return promptly")
	}
}

// A stalled subscription is dropped the same way: the node that went silent is
// the one Unsubscribe would wait for.
func TestIngestor_Run_StallDoesNotWaitForASilentNode(t *testing.T) {
	ws, err := rpc.DialWebsocket(context.Background(), silentWS(t, true), "")
	require.NoError(t, err)
	defer ws.Close()
	client := &subscribeOnly{fakeRPCClient: newFakeRPCClient(), client: &Client{ws: ws}}
	ing := NewIngestor(client, &fakeSink{}, "0xpool", testLogger())
	ing.headTimeout = 50 * time.Millisecond

	done := make(chan error, 1)
	go func() { done <- ing.runOnce(context.Background()) }()
	select {
	case err := <-done:
		assert.ErrorContains(t, err, "no head for")
	case <-time.After(2 * time.Second):
		t.Fatal("a stalled subscription was not dropped promptly")
	}
}

// Heads that arrive while a long backfill holds the ingestor up still count as
// arriving, however many of them queue behind it.
func TestIngestor_Run_RecordsHeadsThatArriveDuringABackfill(t *testing.T) {
	client := newFakeRPCClient()
	entered, release := make(chan struct{}), make(chan struct{})
	sink := &blockingSink{entered: entered, release: release}
	ing := NewIngestor(client, sink, "0xpool", testLogger())
	m := metrics.NewIndexerMetrics(prometheus.NewRegistry())
	ing.SetMetrics(m)
	runIngestor(t, ing)
	t.Cleanup(func() { close(release) }) // runs before runIngestor's cleanup

	client.blocksCh <- &Block{Number: 10, Hash: "0xb10", ParentHash: "0xb9"}
	<-entered
	for n := uint64(11); n < 60; n++ { // more than every channel in between holds
		select {
		case client.blocksCh <- &Block{Number: n}:
		case <-time.After(2 * time.Second):
			t.Fatalf("head %d was not taken off the subscription", n)
		}
	}
	m.LastHeadTimestamp.Set(0)
	client.blocksCh <- &Block{Number: 60}
	assert.Eventually(t, func() bool { return testutil.ToFloat64(m.LastHeadTimestamp) > 0 }, 2*time.Second, 5*time.Millisecond)
}

// blockingSink reports its first block on entered, then blocks until release.
type blockingSink struct {
	fakeSink
	entered, release chan struct{}
	once             sync.Once
}

func (s *blockingSink) OnBlock(ctx context.Context, b *Block, logs []Log) error {
	s.once.Do(func() { close(s.entered) })
	<-s.release
	return s.fakeSink.OnBlock(ctx, b, logs)
}

// subscribeOnly is the fake node with a real websocket subscription.
type subscribeOnly struct {
	*fakeRPCClient
	client *Client
}

func (s *subscribeOnly) SubscribeNewHeads(ctx context.Context) (*HeadSubscription, error) {
	defer s.subscribes.Add(1)
	return s.client.SubscribeNewHeads(ctx)
}

// gatedSink holds every dispatch until release is closed.
type gatedSink struct {
	fakeSink
	release chan struct{}
}

func (s *gatedSink) OnBlock(ctx context.Context, b *Block, logs []Log) error {
	<-s.release
	return s.fakeSink.OnBlock(ctx, b, logs)
}

// Queued heads are processed one at a time, each one past the cursor, so lag
// has to be measured against the newest head received, not the one in hand.
func TestIngestor_Run_LagCountsQueuedHeads(t *testing.T) {
	client := newFakeRPCClient()
	sink := &gatedSink{release: make(chan struct{})}
	ing := NewIngestor(client, sink, "0xpool", testLogger())
	m := metrics.NewIndexerMetrics(prometheus.NewRegistry())
	ing.SetMetrics(m)
	ing.SeedCursor(10)
	for n := 11; n <= 15; n++ {
		client.blocksCh <- &Block{Number: uint64(n), Hash: fmt.Sprintf("0xb%d", n)}
	}
	runIngestor(t, ing)
	release := sync.OnceFunc(func() { close(sink.release) })
	t.Cleanup(release) // runs before the ingestor is stopped

	lag := func() float64 { return testutil.ToFloat64(m.IngestionLag) }
	assert.Eventually(t, func() bool { return lag() == 4 }, 2*time.Second, 5*time.Millisecond,
		"newest head 15, cursor 10: 11..14 are pending before it")
	release()
	assert.Eventually(t, func() bool { b, _, _ := sink.snapshot(); return len(b) == 5 && lag() == 0 },
		2*time.Second, 5*time.Millisecond)
}

func TestIngestor_RewindTo_ShowsInLagAtOnce(t *testing.T) {
	ing := NewIngestor(newFakeRPCClient(), &fakeSink{}, "0xpool", testLogger())
	m := metrics.NewIndexerMetrics(prometheus.NewRegistry())
	ing.SetMetrics(m)
	require.NoError(t, ing.processBlock(context.Background(), &Block{Number: 20, Hash: "0xb20"}))

	ing.RewindTo(15)

	assert.Equal(t, float64(4), testutil.ToFloat64(m.IngestionLag))
}
