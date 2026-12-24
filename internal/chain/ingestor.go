package chain

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"miniedge/blockchain/internal/metrics"
)

// defaultReconnectDelay is how long Run waits before retrying after the
// WebSocket subscription drops, so a flapping connection doesn't spin the
// CPU in a tight resubscribe loop.
const defaultReconnectDelay = 5 * time.Second

// defaultHeadTimeout is how long a subscription may go without a head before
// it counts as stalled. Base mines one every two seconds.
const defaultHeadTimeout = 60 * time.Second

// ReorgEvent describes a detected chain reorganization: the tip we thought
// was canonical got replaced by a different block.
//
// Only ReorgDetector (reorg.go) produces these. The ingestor used to build
// one itself, from the single fact a newHeads subscription gives it — the
// arriving head's parent hash — which meant CommonAncestor was always
// NewTip-1 and Depth always 1, no matter how deep the fork really went. A
// sink feeding that into store.MarkOrphaned(CommonAncestor+1, OldTip)
// would under-orphan every reorg deeper than one block, leaving abandoned
// rows marked canonical forever. That check is retired: the detector walks
// the new fork block by block, following parent hashes, until it reaches a
// block both chains provably share, so the values below are measured
// rather than assumed.
type ReorgEvent struct {
	OldTip uint64
	NewTip uint64
	// CommonAncestor is the highest block both the old and new chain
	// provably agree on — a height at which two chained, verified hashes
	// were compared and found equal.
	CommonAncestor uint64
	Depth          int
	DetectedAt     time.Time
}

// EventSink receives the events the ingestor produces as it follows the
// chain. It is an interface — not a direct dependency on *store.Store —
// so the ingestor never has to know about Postgres, transactions, or SQL:
// it just calls OnBlock/OnReorg and lets whatever is on the other
// side (Pipeline in production, a fake in tests) decide what to do with
// them. That keeps the ingestor testable without a database and keeps "how
// do we write to the store" out of the "how do we follow the chain" logic.
//
// Reorg detection lives on the sink's side of this interface, not the
// ingestor's: resolving a reorg means orphaning stored rows and versioning
// that rollback in one transaction, which is exactly the store knowledge
// this interface exists to keep out of the ingestor. So the ingestor
// dispatches blocks in order and Pipeline.OnBlock runs each one through
// the ReorgDetector, calling OnReorg itself once the rollback is durable.
//
// A block arrives together with all of its Swap logs, in one call, and
// that is a correctness requirement rather than a convenience. The sink
// records a block's presence as the marker for "this height is ingested";
// if the block row could commit while its logs were still to come, a crash
// in between would leave a height that looks complete but has lost its
// swaps, and no later pass could tell. Handing the sink everything at once
// lets it write the whole height atomically, which is what makes recorded
// history safe to resume from.
type EventSink interface {
	OnBlock(ctx context.Context, b *Block, logs []Log) error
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
	Logs(ctx context.Context, blockHash, addr string) ([]Log, error)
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
	// headTimeout is how long a subscription may deliver nothing before it
	// is dropped. Zero is not valid; NewIngestor sets it.
	headTimeout time.Duration

	// lastBlock is the height of the most recently dispatched block, used
	// to detect gaps that need backfilling (see processBlock). It is
	// advanced only after a block has been dispatched successfully, so a
	// sink error leaves the gap open and the next head backfills over it.
	lastBlock uint64

	// rewindTarget/hasRewind hold a pending backfill rewind requested by
	// RewindTo, consumed by the next processBlock. It is kept separate
	// from lastBlock rather than just lowering it, because RewindTo is
	// called from inside a dispatch — the sink resolves the reorg while
	// OnBlock is still running — and that dispatch sets lastBlock to the
	// block it just delivered on the way out, which would overwrite the
	// rewind on the spot.
	rewindTarget uint64
	hasRewind    bool

	// newestHead and lagCursor are the two ends of IngestionLag. They have
	// their own lock because receiveHeads learns of new heads while
	// processBlock is still busy with older ones.
	lagMu      sync.Mutex
	newestHead uint64
	lagCursor  uint64

	// metrics is where IngestionLag and ConsecutiveFailures are set as new
	// heads arrive (see processBlock). Nil until a caller sets it with
	// SetMetrics; every write through it is guarded by a nil check, so an
	// Ingestor built without one (every existing NewIngestor call site,
	// including every test in this package) behaves exactly as before.
	metrics *metrics.IndexerMetrics

	// consecutiveFailures counts, at any moment, how many chain heads in a
	// row processBlock has failed to fully ingest. It is what
	// metrics.IndexerMetrics.ConsecutiveFailures reports -- see that
	// field's doc comment for why it exists as a signal distinct from
	// IngestionLag. Reset to zero the instant one head succeeds.
	consecutiveFailures int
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
		headTimeout:    defaultHeadTimeout,
	}
}

// RewindTo moves the ingestor's backfill cursor back to block n, so the
// next head it receives backfills everything above n instead of trusting
// that those heights are already ingested.
//
// This is how a resolved reorg gets *re-ingested*, which is a separate job
// from rolling it back. The sink's rollback marks the abandoned fork's
// swap rows orphaned and deletes its blocks rows, leaving every height
// between the common ancestor and the old tip empty — but nothing has
// fetched the blocks that replaced them, and the ingestor's cursor still
// sits at the old tip, so its gap check sees no gap. Rewinding to the
// common ancestor turns those heights back into a gap the ordinary
// backfill path fills in. Re-delivering blocks that were already stored is
// harmless: both AppendBlock and AppendSwapEvent are keyed so a repeat
// insert does nothing.
//
// Wire it to the sink's reorg notifications once, at startup:
//
//	pipeline.WatchReorgs(func(ev chain.ReorgEvent) {
//		ingestor.RewindTo(ev.CommonAncestor)
//	})
//
// The rewind is applied by the next processBlock, and only ever moves the
// cursor backwards: if several reorgs are resolved before then, the lowest
// target wins, so no height can be skipped forward.
//
// This handles the in-process case only. It is a live request held in
// memory, so a crash erases it — which is why it is not what the design
// relies on for correctness. Recorded history is: the same rollback that
// creates the need for a rewind also deletes the abandoned fork's blocks
// rows, so store.ResumePoint finds the identical range on the next start.
// RewindTo just saves a restart from being needed.
func (i *Ingestor) RewindTo(n uint64) {
	if !i.hasRewind || n < i.rewindTarget {
		i.rewindTarget, i.hasRewind = n, true
		i.noteCursor()
	}
}

// SeedCursor sets the ingestor's backfill cursor to n at startup, so the
// first head it receives backfills everything above n instead of being
// treated as the beginning of history.
//
// This is the counterpart to RewindTo, and it is a separate method because
// it answers a different question. RewindTo asks "go back to here", and
// refuses to move forward — which on a freshly built Ingestor, whose
// cursor is 0, means it can never set anything at all. SeedCursor states
// where ingestion is resuming from, which is only knowable from the store
// and only meaningful before the first head arrives.
//
// Callers pass store.ResumePoint's answer. Leaving it unseeded is what a
// genuine first-ever start does: with a zero cursor the ingestor treats
// the first head as the start of its history rather than trying to
// backfill the entire chain behind it.
func (i *Ingestor) SeedCursor(n uint64) {
	i.lastBlock = n
	i.hasRewind = false
	i.noteCursor()
}

// noteHead records a received head. The highest one counts, so a repeated or
// late head cannot hide a backlog.
func (i *Ingestor) noteHead(n uint64) {
	i.lagMu.Lock()
	defer i.lagMu.Unlock()
	i.newestHead = max(i.newestHead, n)
	i.setLag()
}

// noteCursor records how far ingestion has got, counting a pending rewind as
// already applied. Only the processing goroutine may call it.
func (i *Ingestor) noteCursor() {
	cursor := i.lastBlock
	if i.hasRewind {
		cursor = min(cursor, i.rewindTarget)
	}
	i.lagMu.Lock()
	defer i.lagMu.Unlock()
	i.lagCursor = cursor
	i.setLag()
}

// setLag updates the gauge. The caller holds lagMu.
func (i *Ingestor) setLag() {
	if i.metrics != nil {
		i.metrics.IngestionLag.Set(float64(ingestionLag(i.lagCursor, i.newestHead)))
	}
}

// SetMetrics wires m into the ingestor so IngestionLag reflects how many
// blocks are still pending between the cursor and the newest head received,
// updated as heads arrive and as blocks are ingested. See
// ingestionLag below for the exact boundary and why head itself is
// excluded; that comment is authoritative. cmd/indexer's
// main() calls this once, with chain.DefaultMetrics; a test that wants to
// assert on a specific value builds its own isolated
// metrics.NewIndexerMetrics(prometheus.NewRegistry()) instead.
func (i *Ingestor) SetMetrics(m *metrics.IndexerMetrics) {
	i.metrics = m
}

// ingestionLag reports how many blocks are strictly pending between the
// ingestor's cursor (last) and the newest head received, not counting that
// head itself.
//
// head itself is deliberately excluded from the count. It is the block that is
// due next when nothing is behind, not backlog sitting in front of it —
// and excluding it is what makes 0 the reading an ordinary, healthy head
// produces: on Base's normal single-block cadence, head is exactly
// last+1, which has no blocks strictly between them. Counting head as lag
// (an earlier version of this function did, returning head-last) made 1
// the permanent steady-state reading instead of 0, which is indistinguishable
// from "one block of unresolved backlog" and leaves no threshold a
// consumer could alert on without hand-tuning around a baseline that isn't
// actually zero. See IngestionLag's own doc comment in internal/metrics for
// the full reasoning about what a non-zero reading, and one that stays
// elevated across several heads, each mean.
//
// last == 0 is treated as "no lag" rather than "head blocks of lag": that
// is a cold start (SeedCursor was never called, or this is the very first
// head this process has ever seen), and a fresh cursor's zero value says
// nothing about how far behind the chain this process actually is —
// reporting head-1 would spike IngestionLag to whatever height the chain
// happens to be at on every single process start. head <= last is the
// ordinary caught-up case (this head is not ahead of what was already
// processed — for instance a duplicate delivery) and reports zero rather
// than a negative number, which a Gauge backed by float64 could represent
// but which would mean something has gone backwards, and nothing in this
// ingestor's design allows that.
func ingestionLag(last, head uint64) int {
	if last == 0 || head <= last {
		return 0
	}
	return int(head-last) - 1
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
		// The one sink failure the ingestor must not shrug off. A halted
		// sink refuses every write, so retrying the subscription would
		// spin forever, logging an error per head and indexing nothing.
		// Returning hands the decision to whoever supervises the process,
		// which is the point of halting in the first place.
		if errors.Is(err, ErrPipelineHalted) {
			i.logger.Error("ingestor: sink halted, stopping", "err", err)
			return err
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

// runOnce holds a single newHeads subscription open until it fails, goes
// headTimeout without a head, or ctx is cancelled, dispatching every header it
// receives.
func (i *Ingestor) runOnce(ctx context.Context) error {
	sub, err := i.client.SubscribeNewHeads(ctx)
	if err != nil {
		return fmt.Errorf("ingestor: subscribe: %w", err)
	}
	// Not waited for: Unsubscribe blocks (up to 10s) on the node's answer,
	// which a silent node never sends, and that would hold up both the
	// resubscribe and a shutdown.
	defer func() { go sub.Unsubscribe() }()

	heads, stop := i.receiveHeads(sub.Blocks)
	defer stop()

	idle := time.NewTimer(i.headTimeout)
	defer idle.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-idle.C:
			return fmt.Errorf("ingestor: no head for %s", i.headTimeout)
		case err, ok := <-sub.Err():
			if !ok || err == nil {
				return fmt.Errorf("ingestor: subscription closed")
			}
			return fmt.Errorf("ingestor: subscription error: %w", err)
		case b, ok := <-heads:
			if !ok {
				return fmt.Errorf("ingestor: subscription closed")
			}
			if err := i.processBlock(ctx, b); err != nil {
				if errors.Is(err, ErrPipelineHalted) {
					return err
				}
				// Everything else is logged and left for the next head to
				// backfill over: the cursor was not advanced, so the
				// height is still pending.
				i.logger.Error("ingestor: process block", "err", err, "block", b.Number)
			}
			// Restarted only now, so time spent processing is not idle time.
			idle.Reset(i.headTimeout)
		}
	}
}

// receiveHeads forwards heads from in, recording when each one arrives. It
// queues them itself because processBlock can be busy with a backfill for far
// longer than a channel buffer lasts, and heads stuck upstream would look like
// heads that stopped. The returned channel closes when in does; stop ends the
// forwarding and returns once it has ended.
//
// shortcut: the queue is unbounded (about 250 bytes a head, roughly 10MB a day
// at one head every two seconds), cap it if a backfill can outlast days of heads.
func (i *Ingestor) receiveHeads(in <-chan *Block) (heads <-chan *Block, stop func()) {
	out, quit := make(chan *Block), make(chan struct{})
	go func() {
		defer close(out)
		var queue []*Block
		for {
			var next *Block
			var send chan<- *Block // nil, so never ready, while the queue is empty
			if len(queue) > 0 {
				next, send = queue[0], out
			}
			select {
			case <-quit:
				return
			case send <- next:
				queue = queue[1:]
			case b, ok := <-in:
				if !ok {
					return
				}
				if i.metrics != nil {
					i.metrics.LastHeadTimestamp.SetToCurrentTime()
				}
				i.noteHead(b.Number)
				queue = append(queue, b)
			}
		}
	}()
	return out, func() {
		close(quit)
		for range out {
		}
	}
}

// processBlock ingests one newly-arrived block, backfilling any gap ahead
// of it first.
//
// A gap shows up whenever this block's number is more than one past the
// last block processed: the WebSocket subscription dropped and
// reconnected (missing whatever was mined in between) is the common case,
// but the same handling also covers a node that coalesces several new
// heads into one notification. Either way, the in-between blocks are
// fetched by number and dispatched exactly like a live block, so the sink
// never sees a hole in block_number.
//
// Backfilling in ascending order is what makes reorg detection possible
// downstream: the sink's ReorgDetector compares each arriving block
// against the block it recorded one height below, so it needs the blocks
// in chain order, not just the heads that happened to survive a
// reconnect. When a reorg coincides with a gap, the fork therefore
// surfaces on the first backfilled block that conflicts — which is the
// earliest point at which it can be resolved correctly.
//
// This loop deliberately does *no* reorg detection of its own. It used to
// compare b.ParentHash against the previously dispatched hash and report a
// depth-1 reorg on any mismatch; see ReorgEvent for why that was wrong and
// what replaced it.
//
// # Progress within a backfill is never lost
//
// dispatchBlock advances i.lastBlock the instant each individual block
// lands, not once at the end of this whole call. That is what makes a
// backfill resumable rather than all-or-nothing: if the gap loop below
// dispatches heights 100..140 successfully and then fails fetching 141, the
// cursor is already sitting at 140 by the time the error returns, because
// each of those 40 successful iterations updated the shared field on its
// way through dispatchBlock. The next head calls this function again, sees
// from == 140, and backfills starting at 141 -- it never re-fetches or
// re-delivers 100..140. See
// TestIngestor_BackfillProgressSurvivesAMidRunFailure for the case this
// paragraph describes, driven through a real (fake-backed) Ingestor rather
// than asserted about in the abstract.
//
// This is precisely what the 2026-08-12 production incident needed and
// didn't have -- except the incident's actual gap (49719299..49860175, all
// rate-limited) never got far enough to exercise it: every attempt failed
// on the very FIRST block of the gap, before dispatchBlock ever ran once,
// so there was no partial progress to lose in the first place. The
// wedge was retry.go's missing backoff (every ~2s, forever, on the same
// immovable block), not this loop discarding work it had already done. Both
// are fixed now -- backoff so a transient failure eventually clears, and
// this comment (plus its test) so a reviewer never has to re-derive that
// the resumability half of the fix was already correct before this task.
func (i *Ingestor) processBlock(ctx context.Context, b *Block) (err error) {
	defer func() {
		if err != nil {
			i.consecutiveFailures++
		} else {
			i.consecutiveFailures = 0
		}
		if i.metrics != nil {
			i.metrics.ConsecutiveFailures.Set(float64(i.consecutiveFailures))
		}
	}()

	i.noteHead(b.Number) // receiveHeads already has; direct callers have not

	// Take the pending rewind now rather than clearing it at the end.
	//
	// The end is too late, because the dispatches below can request a
	// rewind of their own: a backfill spanning several heights can resolve
	// a reorg partway through, and resolving one deletes the blocks rows it
	// abandons — including heights this very loop has already written. A
	// clear at the end cannot tell that fresh request apart from the one
	// the loop set out to satisfy, so it discarded both, leaving a hole
	// the cursor had already moved past. Nothing errors, nothing halts, and
	// no later head looks back.
	//
	// Taking it up front means anything RewindTo records from here on is
	// unambiguously new. What that costs is the reason the clear was moved
	// to the end in the first place — a failed backfill would lose the
	// request — so every failure path below puts it back.
	from := i.lastBlock
	consumedTarget, hadRewind := i.rewindTarget, i.hasRewind
	if hadRewind && consumedTarget < from {
		from = consumedTarget
	}
	i.hasRewind = false

	if from != 0 && b.Number > from+1 {
		for n := from + 1; n < b.Number; n++ {
			// Checked once per height rather than relying solely on each
			// RPC call to notice cancellation on its own. A retryable
			// failure's backoff sleep (retry.go) already reacts to ctx
			// promptly, but a large gap can also run many *successful*
			// fetches in a row, and without this a SIGTERM arriving mid-run
			// would not be noticed again until the current fetch happened
			// to finish — fine for one RPC round trip, not fine for a
			// gap wide enough to take minutes. Every height already
			// dispatched before this fires stays dispatched: the cursor
			// advance is per-block (see this function's doc comment), so
			// stopping here loses no progress, only the remainder of the
			// gap, which the next head backfills exactly as it would after
			// any other partial failure.
			if err := ctx.Err(); err != nil {
				i.restoreRewind(hadRewind, consumedTarget)
				return err
			}
			gapBlock, err := i.client.BlockByNumber(ctx, n)
			if err != nil {
				i.restoreRewind(hadRewind, consumedTarget)
				return fmt.Errorf("ingestor: backfill block %d: %w", n, err)
			}
			if err := i.dispatchBlock(ctx, gapBlock); err != nil {
				i.restoreRewind(hadRewind, consumedTarget)
				return fmt.Errorf("ingestor: backfill block %d: %w", n, err)
			}
		}
	}

	if err := i.dispatchBlock(ctx, b); err != nil {
		i.restoreRewind(hadRewind, consumedTarget)
		return err
	}
	return nil
}

// restoreRewind puts back a rewind request that this call took but did not
// manage to fill, without losing a deeper one that arrived meanwhile.
//
// A node that cannot yet serve a height on a new fork is the *normal*
// condition right after a reorg, so a backfill failing partway is expected
// rather than exotic. Without this the request would be gone, the next head
// would backfill from the cursor instead, and those heights would be
// skipped for good with no error ever raised again. Going back through
// RewindTo rather than assigning the fields directly is what keeps the
// deeper of the two targets when the dispatches also asked for one.
func (i *Ingestor) restoreRewind(had bool, target uint64) {
	if had {
		i.RewindTo(target)
	}
}

// dispatchBlock sends one block together with its pool Swap logs to the
// sink, then records it as the new tip for the next call's gap check.
//
// The logs are fetched before the sink is called, and any failure —
// fetching them or writing them — returns without advancing the cursor.
// Both details are load-bearing. The cursor is what tells the next head
// whether a height still needs ingesting, so advancing it past a height
// whose data did not land is how swaps get lost silently: nothing errors,
// nothing retries, and the missing rows are indistinguishable from a
// block that genuinely had no swaps. Leaving the cursor where it is turns
// the same failure into a gap the next head backfills over, and the
// sink's writes are keyed so re-delivering a height that partly succeeded
// costs nothing.
//
// A permanently undecodable log therefore retries on every head rather
// than being dropped. That is deliberate: a loud, visible stall is
// recoverable by a human, and silent data loss is not.
func (i *Ingestor) dispatchBlock(ctx context.Context, b *Block) error {
	logs, err := i.client.Logs(ctx, b.Hash, i.poolAddr)
	if err != nil {
		return fmt.Errorf("getLogs %d: %w", b.Number, err)
	}
	// Checked here so nothing downstream ever sees a log that is not this
	// block's. An ordinary error: the cursor stays and the next head retries.
	for _, l := range logs {
		if l.BlockHash != b.Hash || l.Removed {
			return fmt.Errorf("getLogs %d: log %d of block %s (removed=%t) does not belong to block %s",
				b.Number, l.LogIndex, l.BlockHash, l.Removed, b.Hash)
		}
	}

	if err := i.sink.OnBlock(ctx, b, logs); err != nil {
		return fmt.Errorf("sink OnBlock %d: %w", b.Number, err)
	}

	i.lastBlock = b.Number
	i.noteCursor()
	return nil
}
