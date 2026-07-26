package chain

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
	blocksCh     chan *Block
	subErrCh     chan error

	blocksByNumber map[uint64]*Block
	logsByBlock    map[uint64][]Log
	logsErr        error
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

func (f *fakeRPCClient) Logs(ctx context.Context, fromBlock, toBlock uint64, addr string) ([]Log, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.logsErr != nil {
		return nil, f.logsErr
	}
	var out []Log
	for n := fromBlock; n <= toBlock; n++ {
		out = append(out, f.logsByBlock[n]...)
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

func (f *fakeSink) OnBlock(ctx context.Context, b *Block) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.onBlockErr != nil {
		return f.onBlockErr
	}
	f.blocks = append(f.blocks, b)
	return nil
}

func (f *fakeSink) OnLog(ctx context.Context, b *Block, l Log) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.logs = append(f.logs, l)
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

// TestIngestor_ProcessBlock_DetectsReorgAfterGapBackfill proves a genuine
// reorg is still detected when it coincides with a gap: blocks 6 and 7
// backfill in cleanly (contiguous with block 5, the last dispatched
// block), but the newly arrived head (block 8) claims a parent that
// doesn't match the just-backfilled block 7 — i.e. the tip itself forked
// on the very last step. This must fire exactly one reorg, distinguishing
// it from the all-contiguous case in TestIngestor_ProcessBlock_BackfillsGap.
func TestIngestor_ProcessBlock_DetectsReorgAfterGapBackfill(t *testing.T) {
	client := newFakeRPCClient()
	sink := &fakeSink{}
	ing := NewIngestor(client, sink, "0xpool", testLogger())

	b5 := &Block{Number: 5, Hash: "0xb5", ParentHash: "0xb4", Timestamp: time.Now()}
	require.NoError(t, ing.processBlock(context.Background(), b5))

	client.addBlock(&Block{Number: 6, Hash: "0xb6", ParentHash: "0xb5", Timestamp: time.Now()})
	client.addBlock(&Block{Number: 7, Hash: "0xb7", ParentHash: "0xb6", Timestamp: time.Now()})
	// Block 8 arrives claiming a parent that is NOT the just-backfilled
	// 0xb7 — the tip forked even though the backfilled gap (6, 7) chains
	// together cleanly.
	b8 := &Block{Number: 8, Hash: "0xb8-fork", ParentHash: "0xNOT-b7", Timestamp: time.Now()}

	require.NoError(t, ing.processBlock(context.Background(), b8))

	blocks, _, reorgs := sink.snapshot()
	require.Len(t, blocks, 4) // 5, 6, 7 backfilled + 8 dispatched
	require.Len(t, reorgs, 1)
	assert.Equal(t, uint64(7), reorgs[0].OldTip, "OldTip must be the true immediate predecessor (7), not the pre-gap tip (5)")
	assert.Equal(t, uint64(8), reorgs[0].NewTip)
}

// TestIngestor_ProcessBlock_DetectsTipReorg proves that when a new head's
// ParentHash doesn't match the hash of the block we last dispatched, the
// ingestor recognizes the previous tip was reorged out: it notifies both
// the sink (via EventSink.OnReorg) and any callback registered through
// OnReorg, before dispatching the new head.
func TestIngestor_ProcessBlock_DetectsTipReorg(t *testing.T) {
	client := newFakeRPCClient()
	sink := &fakeSink{}
	ing := NewIngestor(client, sink, "0xpool", testLogger())

	var mu sync.Mutex
	var callbackEvents []ReorgEvent
	ing.OnReorg(func(ev ReorgEvent) {
		mu.Lock()
		defer mu.Unlock()
		callbackEvents = append(callbackEvents, ev)
	})

	b10 := &Block{Number: 10, Hash: "0xb10", ParentHash: "0xb9", Timestamp: time.Now()}
	require.NoError(t, ing.processBlock(context.Background(), b10))

	// A new block 11 arrives, but its parent is NOT 0xb10 — the tip we
	// just processed was reorged out and replaced.
	b11 := &Block{Number: 11, Hash: "0xb11", ParentHash: "0xNOT-b10", Timestamp: time.Now()}
	require.NoError(t, ing.processBlock(context.Background(), b11))

	_, _, reorgs := sink.snapshot()
	require.Len(t, reorgs, 1)
	assert.Equal(t, uint64(10), reorgs[0].OldTip)
	assert.Equal(t, uint64(11), reorgs[0].NewTip)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, callbackEvents, 1)
	assert.Equal(t, reorgs[0], callbackEvents[0])
}

// TestIngestor_ProcessBlock_NoReorgOnFirstBlock proves the reorg check
// doesn't fire on the very first block the ingestor ever sees (there is no
// previous tip to compare against, so nothing should be reported).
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
