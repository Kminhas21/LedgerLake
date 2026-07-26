package chain

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

// defaultReconnectDelay is how long Run waits before retrying after the
// WebSocket subscription drops, so a flapping connection doesn't spin the
// CPU in a tight resubscribe loop.
const defaultReconnectDelay = 5 * time.Second

// ReorgEvent describes a detected chain reorganization: the tip we thought
// was canonical got replaced by a different block.
type ReorgEvent struct {
	OldTip uint64
	NewTip uint64
	// CommonAncestor is the highest block both the old and new chain
	// agree on. The ingestor only ever sees the *new* head's immediate
	// parent — it has no way to know, from a newHeads subscription alone,
	// how many blocks back the fork actually goes. So this is a lower
	// bound (NewTip-1), not a verified common ancestor; a component that
	// walks stored chain history (comparing against the blocks table) is
	// needed to find the real one and to figure out Depth precisely.
	//
	// TODO(Task 6): that component is ReorgDetector (reorg.go). The
	// provisional event built in processBlock below is a stopgap only —
	// a sink that wires OnReorg straight into
	// store.MarkOrphaned(ev.CommonAncestor+1, ev.OldTip) using *this*
	// event will under-orphan any fork deeper than one block, because
	// CommonAncestor here is always NewTip-1 regardless of true depth.
	// Task 6's EventSink should run new blocks through ReorgDetector —
	// which walks the new fork block by block, following parent hashes,
	// until it reaches a block both chains provably share — and use *its*
	// ReorgEvent for any MarkOrphaned call, not this hardcoded one.
	// NewReorgDetector needs a chain.BlockFetcher for that walk; *Client
	// already satisfies it.
	CommonAncestor uint64
	Depth          int
	DetectedAt     time.Time
}

// EventSink receives the events the ingestor produces as it follows the
// chain. It is an interface — not a direct dependency on *store.Store —
// so the ingestor never has to know about Postgres, transactions, or SQL:
// it just calls OnBlock/OnLog/OnReorg and lets whatever is on the other
// side (a Postgres-backed sink in production, a fake in tests) decide what
// to do with them. That keeps the ingestor testable without a database and
// keeps "how do we write to the store" out of the "how do we follow the
// chain" logic.
type EventSink interface {
	OnBlock(ctx context.Context, b *Block) error
	OnLog(ctx context.Context, b *Block, l Log) error
	OnReorg(ctx context.Context, ev ReorgEvent) error
}

// RPCClient is the subset of *Client the ingestor depends on. The
// ingestor takes this interface rather than a concrete *Client so tests
// can drive its reconnect/backfill/dispatch/chain-id logic against a fake
// node, without dialing a real Base RPC endpoint. *Client implements it
// unchanged.
type RPCClient interface {
	ChainID(ctx context.Context) (uint64, error)
	SubscribeNewHeads(ctx context.Context) (*HeadSubscription, error)
	BlockByNumber(ctx context.Context, n uint64) (*Block, error)
	Logs(ctx context.Context, fromBlock, toBlock uint64, addr string) ([]Log, error)
}

var _ RPCClient = (*Client)(nil)

// Ingestor is the long-running loop that follows new blocks on Base and
// feeds Swap events for one pool to an EventSink.
type Ingestor struct {
	client   RPCClient
	poolAddr string
	sink     EventSink
	logger   *slog.Logger

	reconnectDelay time.Duration

	// lastBlock/lastHash track the most recently dispatched block, used
	// both to detect gaps that need backfilling and to notice when the
	// chain has reorganized out from under us (see processBlock).
	lastBlock uint64
	lastHash  string

	reorgCallbacks []func(ReorgEvent)
}

// NewIngestor builds an Ingestor that will read new blocks and pool
// swap logs from client and hand them to sink.
func NewIngestor(client RPCClient, sink EventSink, poolAddr string, logger *slog.Logger) *Ingestor {
	if logger == nil {
		logger = slog.Default()
	}
	return &Ingestor{
		client:         client,
		sink:           sink,
		poolAddr:       poolAddr,
		logger:         logger,
		reconnectDelay: defaultReconnectDelay,
	}
}

// OnReorg registers a callback invoked whenever the ingestor notifies its
// sink of a reorg. This exists for callers that only want to observe
// reorgs (metrics, alerting, logging) without implementing the full
// EventSink interface just to get at OnReorg.
func (i *Ingestor) OnReorg(fn func(ReorgEvent)) {
	i.reorgCallbacks = append(i.reorgCallbacks, fn)
}

// verifyChainID confirms the connected node is actually Base mainnet
// before Run does anything else. Without this check, pointing the
// ingestor's RPC URLs at the wrong network (a testnet, a different L2, a
// typo'd endpoint) would connect successfully and every subsequent read
// would return plausible-looking data from the wrong chain, with nothing
// ever erroring — silently corrupting the index. Failing fast here turns
// that into an immediate, obvious startup error instead.
func (i *Ingestor) verifyChainID(ctx context.Context) error {
	id, err := i.client.ChainID(ctx)
	if err != nil {
		return fmt.Errorf("ingestor: chain id check: %w", err)
	}
	if id != BaseMainnetChainID {
		return fmt.Errorf("ingestor: connected node reports chain id %d, want %d (Base mainnet)", id, BaseMainnetChainID)
	}
	return nil
}

// Run verifies the connected node is Base mainnet, then subscribes to new
// block headers and pumps block + Swap log events to the sink until ctx is
// cancelled. If the subscription drops (a dropped WebSocket connection is
// normal — proxies and RPC providers recycle them regularly), Run
// resubscribes after a short delay rather than giving up: an ingestor that
// exits on every network blip would need an external supervisor restarting
// it constantly, so retrying here is what makes "long-running" true.
func (i *Ingestor) Run(ctx context.Context) error {
	if err := i.verifyChainID(ctx); err != nil {
		return err
	}

	for {
		err := i.runOnce(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		i.logger.Error("ingestor: subscription lost, will retry",
			"err", err, "retry_in", i.reconnectDelay)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(i.reconnectDelay):
		}
	}
}

// runOnce holds a single newHeads subscription open until it fails or ctx
// is cancelled, dispatching every header it receives.
func (i *Ingestor) runOnce(ctx context.Context) error {
	sub, err := i.client.SubscribeNewHeads(ctx)
	if err != nil {
		return fmt.Errorf("ingestor: subscribe: %w", err)
	}
	defer sub.Unsubscribe()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err, ok := <-sub.Err():
			if !ok || err == nil {
				return fmt.Errorf("ingestor: subscription closed")
			}
			return fmt.Errorf("ingestor: subscription error: %w", err)
		case b, ok := <-sub.Blocks:
			if !ok {
				return fmt.Errorf("ingestor: subscription closed")
			}
			if err := i.processBlock(ctx, b); err != nil {
				i.logger.Error("ingestor: process block", "err", err, "block", b.Number)
			}
		}
	}
}

// processBlock ingests one newly-arrived block, first backfilling any gap
// and reporting any tip reorg it implies.
//
// A gap shows up whenever this block's number is more than one past the
// last block processed: the WebSocket subscription dropped and
// reconnected (missing whatever was mined in between) is the common case,
// but the same handling also covers a node that coalesces several new
// heads into one notification. Either way, the in-between blocks are
// fetched by number and dispatched exactly like a live block, so the sink
// never sees a hole in block_number.
//
// A tip reorg shows up when the new block's ParentHash doesn't match the
// hash of its true immediate predecessor (block b.Number-1) that we
// dispatched: the tip we thought was canonical just got replaced. This is
// a best-effort, tip-only signal (see ReorgEvent.CommonAncestor) —
// detecting reorgs that go deeper than one block, by comparing against
// stored chain history, is a separate component's job, not this loop's.
//
// The backfill runs first, on purpose: it is what makes i.lastHash the
// hash of b.Number-1 (the block immediately before b) rather than
// whatever block we last happened to dispatch before a gap. Checking the
// reorg condition before backfilling compares b against a block that
// isn't its parent at all — b.Number-1, not i.lastBlock — which is
// guaranteed to look like a mismatch on every ordinary multi-block gap
// (e.g. after any WebSocket reconnect that missed a block) and fires a
// false "reorg" even on a perfectly contiguous chain.
func (i *Ingestor) processBlock(ctx context.Context, b *Block) error {
	if i.lastBlock != 0 && b.Number > i.lastBlock+1 {
		for n := i.lastBlock + 1; n < b.Number; n++ {
			gapBlock, err := i.client.BlockByNumber(ctx, n)
			if err != nil {
				return fmt.Errorf("ingestor: backfill block %d: %w", n, err)
			}
			if err := i.dispatchBlock(ctx, gapBlock); err != nil {
				return fmt.Errorf("ingestor: backfill block %d: %w", n, err)
			}
		}
	}

	if i.lastHash != "" && b.ParentHash != i.lastHash {
		i.notifyReorg(ctx, ReorgEvent{
			OldTip:         i.lastBlock,
			NewTip:         b.Number,
			CommonAncestor: b.Number - 1,
			Depth:          1,
			DetectedAt:     time.Now(),
		})
	}

	return i.dispatchBlock(ctx, b)
}

// notifyReorg tells the sink about a detected reorg and fans it out to
// every callback registered via OnReorg. A sink error is logged, not
// returned: a reorg notification failing to persist shouldn't stop the
// ingestor from continuing to follow the (new) canonical chain.
func (i *Ingestor) notifyReorg(ctx context.Context, ev ReorgEvent) {
	if err := i.sink.OnReorg(ctx, ev); err != nil {
		i.logger.Error("ingestor: sink OnReorg", "err", err)
	}
	for _, fn := range i.reorgCallbacks {
		fn(ev)
	}
}

// dispatchBlock sends one block and its pool Swap logs to the sink, then
// records it as the new tip for the next call's gap/reorg checks.
func (i *Ingestor) dispatchBlock(ctx context.Context, b *Block) error {
	if err := i.sink.OnBlock(ctx, b); err != nil {
		return fmt.Errorf("sink OnBlock: %w", err)
	}

	logs, err := i.client.Logs(ctx, b.Number, b.Number, i.poolAddr)
	if err != nil {
		return fmt.Errorf("getLogs %d: %w", b.Number, err)
	}
	for _, l := range logs {
		if err := i.sink.OnLog(ctx, b, l); err != nil {
			i.logger.Error("ingestor: sink OnLog", "err", err, "block", b.Number, "log_index", l.LogIndex)
		}
	}

	i.lastBlock = b.Number
	i.lastHash = b.Hash
	return nil
}
