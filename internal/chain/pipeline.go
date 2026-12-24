package chain

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"strings"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"

	"miniedge/blockchain/internal/metrics"
	"miniedge/blockchain/internal/store"
	"miniedge/blockchain/internal/views"
)

// ErrPipelineHalted wraps every error a halted Pipeline returns, so a
// caller can tell "this one block failed, try again" apart from "this
// indexer has stopped and needs a human" with errors.Is instead of by
// inspecting message text.
var ErrPipelineHalted = errors.New("chain: pipeline halted")

// A height whose block keeps contradicting recorded history is recovered only
// after this many rejections spread over at least this long. Live heads arrive
// about five a second, so the count alone would run out within a second, while a
// node can lag behind a reorg for a few.
const (
	recoverAfterRejections = 3
	recoverAfter           = 10 * time.Second
)

// Pipeline is the production EventSink: it is what finally ties the
// ingestor's stream of blocks and Swap logs to the reorg detector and to
// Postgres.
//
// Responsibilities, in the order OnBlock performs them:
//
//  1. Ask the ReorgDetector whether the arriving block continues the chain
//     we have been recording, or replaces part of it.
//  2. Persist the answer — the orphaning of the abandoned fork, the
//     commit_log row that versions that orphaning, and the new block —
//     inside a single transaction.
//  3. Only then tell observers a reorg happened.
//
// The ordering in 2 and 3 is not stylistic. A ReorgEvent is a once-only
// signal: by the time CheckAncestor returns one it has already recorded
// the new block and dropped the abandoned fork from its ring, so
// redelivering the same head yields (nil, nil) and the reorg cannot be
// re-derived from the stream (see the CONTRACT FOR THE CALLER comment in
// reorg.go). The head must therefore be durably accounted for before
// anything downstream is allowed to believe it, and a write that fails
// while a reorg is in flight is not something a retry can fix — it halts
// the pipeline, and recovery comes from the store via Resume.
type Pipeline struct {
	store    *store.Store
	detector *ReorgDetector
	logger   *slog.Logger

	// metrics is where a committed reorg's ReorgsDetected and RowsOrphaned
	// observations are recorded (see OnBlock). Nil until a caller sets it
	// with SetMetrics -- deliberately not a NewPipeline parameter, so every
	// existing call site (production and every test in this package) keeps
	// compiling and behaving exactly as before. Every write through it is
	// guarded by a nil check rather than this field being required, the
	// same "instrumentation is optional, correctness never depends on it"
	// contract Ingestor.metrics follows.
	metrics *metrics.IndexerMetrics

	// onRecover is told the new resume point after recover has discarded
	// history. NewIndexer sets it to rewind the ingestor.
	onRecover func(resumeAt uint64)

	// rejectedHeight has been rejected rejections times in a row, the first
	// at rejectedSince. Only the ingestor's goroutine touches these.
	rejectedHeight uint64
	rejections     int
	rejectedSince  time.Time

	// mu guards everything below it. The ingestor drives a single head
	// loop today, but the halt state is also read by whatever supervises
	// the process, so it needs to be safe to touch from another goroutine.
	mu             sync.Mutex
	haltReason     error
	onHalt         func(error)
	reorgObservers []func(ReorgEvent)
}

var _ EventSink = (*Pipeline)(nil)

// NewPipeline wires a store and a reorg detector into an EventSink the
// ingestor can drive. A nil logger falls back to slog.Default().
func NewPipeline(s *store.Store, detector *ReorgDetector, logger *slog.Logger) *Pipeline {
	if logger == nil {
		logger = slog.Default()
	}
	return &Pipeline{store: s, detector: detector, logger: logger}
}

// WatchReorgs registers a callback invoked once per reorg, after that
// reorg has been durably recorded. Metrics and alerting hook in here
// without having to implement EventSink.
func (p *Pipeline) WatchReorgs(fn func(ReorgEvent)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.reorgObservers = append(p.reorgObservers, fn)
}

// SetMetrics wires m into the pipeline so a reorg OnBlock resolves and
// commits gets recorded on it. It is a post-construction setter rather than
// a WatchReorgs callback because a ReorgEvent alone does not carry the
// orphaned row count OnBlock's own transaction produces (see RowsOrphaned's
// doc comment in internal/metrics) -- recording both from one call site,
// right where both values are already in scope, avoids threading that count
// through the observer interface just for this one caller.
//
// cmd/indexer's main() calls this once, with chain.DefaultMetrics. Tests
// that want to assert on specific values pass their own
// metrics.NewIndexerMetrics(prometheus.NewRegistry()) instead — see
// internal/metrics' own doc comment for why an isolated registry, never the
// global default, is what a test needs.
func (p *Pipeline) SetMetrics(m *metrics.IndexerMetrics) {
	p.metrics = m
}

// OnHalt registers the operator-notification hook, called exactly once if
// the pipeline ever halts. This is the seam a main() uses to page someone
// and shut the process down; the pipeline itself only guarantees that it
// stops writing.
func (p *Pipeline) OnHalt(fn func(error)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.onHalt = fn
}

// Halted reports why the pipeline stopped, or nil while it is running.
// The state latches: nothing clears it short of restarting the process
// once the underlying problem has been investigated.
func (p *Pipeline) Halted() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.haltReason
}

// halt latches the pipeline into its stopped state and returns the error
// callers should propagate. Halting is deliberately louder than returning
// an error: a returned error only fails one block (the ingestor logs it
// and moves on to the next head), whereas the conditions handled here mean
// every subsequent write would be built on an index we can no longer prove
// is consistent.
func (p *Pipeline) halt(cause error) error {
	reason := fmt.Errorf("%w: %w", ErrPipelineHalted, cause)

	p.mu.Lock()
	first := p.haltReason == nil
	if first {
		p.haltReason = reason
	}
	stored, onHalt := p.haltReason, p.onHalt
	p.mu.Unlock()

	if first {
		p.logger.Error("pipeline halted; ingestion stopped pending operator action", "err", cause)
		if onHalt != nil {
			onHalt(reason)
		}
	}
	return stored
}

// OnBlock records one block and all of its Swap logs, resolving any chain
// reorganization the block implies first.
//
// Everything lands in a single transaction: the rollback of an abandoned
// fork, the commit_log row versioning that rollback, the block row, its
// swap rows, and the commit_log row versioning those. The block row is
// what store.ResumePoint treats as proof that a height is ingested, so it
// must never be able to commit without the data it stands for — a block
// row present with its swaps missing is indistinguishable from a block
// that had no swaps, and no later pass could tell the difference.
//
// The blocks row itself gets no commit_log entry. commit_log versions the
// swap_events ledger — that is what 'append' and 'rollback' rows describe,
// and what replaying them in version_id order reconstructs. blocks is
// chain metadata driving reorg handling and confidence promotion, not a
// versioned dataset.
func (p *Pipeline) OnBlock(ctx context.Context, b *Block, logs []Log) error {
	if err := p.Halted(); err != nil {
		return err
	}
	// Unreachable from the ingestor, which never dispatches a nil block —
	// but every path below reads b.Number, including the error paths, so a
	// nil here would panic while formatting the error that reported it.
	if b == nil {
		return fmt.Errorf("chain: pipeline: nil block")
	}

	// Before anything is consumed or written: does recorded history already
	// say a different block sits at this height? A block obtained by number
	// is not proof of canonicity, and accepting a stale one here would both
	// splice two forks into the blocks table and — since AppendSwapEvent
	// restores an orphaned row on re-delivery — serve a losing fork's trade
	// as canonical again. This check records nothing, so a rejection is
	// retryable: the next head asks the node again.
	if err := p.detector.CheckDescendant(b); err != nil {
		return p.reject(ctx, b, fmt.Errorf("chain: pipeline: block %d: %w", b.Number, err))
	}

	ev, err := p.detector.CheckAncestor(ctx, b)
	if err != nil {
		switch {
		case errors.Is(err, ErrChainGap):
			// Advisory. The detector could not verify continuity because
			// nothing was recorded at this block's parent height — the
			// normal aftermath of a WebSocket reconnect that missed a few
			// blocks. It has still recorded the block and moved its tip
			// forward, and no evidence of a reorg exists, so stopping here
			// would wedge the indexer on an everyday event.
			p.logger.Warn("chain continuity unverified; continuing",
				"block", b.Number, "err", err)
		case errors.Is(err, ErrNoCommonAncestor):
			// A hole still being refilled stops the walk however shallow
			// the fork is, and nothing was recorded, so ask again. Recovery
			// removes the hole, so a fork that really is too deep ends up
			// below.
			if p.detector.hasHole() {
				return p.reject(ctx, b, fmt.Errorf("chain: pipeline: reorg check for block %d: %w", b.Number, err))
			}
			// The fork is deeper than the detector's lookback window. There
			// is no proven divergence point, and orphaning a guessed range
			// would corrupt the index in a way nothing downstream could
			// detect. Stop and alert.
			return p.halt(fmt.Errorf("unrecoverable reorg at block %d: %w", b.Number, err))
		default:
			// ErrFetchBlock and anything else: the detector rejected the
			// block *before* recording it or touching its ring, so its
			// state is exactly as it was. Redelivering this head re-derives
			// the same answer, which makes this a retry, not a stop.
			return fmt.Errorf("chain: pipeline: reorg check for block %d: %w", b.Number, err)
		}
	}

	if b.Number == p.rejectedHeight {
		p.rejections = 0
	}

	// From here until the transaction commits, a non-nil ev is a fact that
	// exists nowhere but this stack frame — see failWithReorgInFlight. Every
	// exit in this window goes through it.

	// Decoding happens before the transaction opens so a malformed payload
	// fails without holding a transaction, and so a block is never
	// half-written because its fifth log turned out to be undecodable.
	events, err := decodeSwapLogs(b, logs)
	if err != nil {
		return p.failWithReorgInFlight(ev, fmt.Errorf("chain: pipeline: block %d: %w", b.Number, err))
	}

	// One transaction. The orphaning and the commit_log row that versions
	// it must land together or not at all: rows orphaned with no recorded
	// version leave the ledger's history lying about what happened, and a
	// version with nothing orphaned claims a rollback that never occurred.
	// The block and its swaps join them for the reason in the doc comment
	// above, and because a reorg's ReorgEvent cannot be replayed — see the
	// type comment — so the write that resolves it gets exactly one
	// attempt.
	//
	// inserted, restored and orphaned are read after the transaction
	// commits, so they are declared out here rather than inside the
	// closure.
	inserted, restored, orphaned := 0, 0, 0

	// WithTx opens transactions at Postgres's default READ COMMITTED. What
	// these invariants need is atomicity — all of these statements commit
	// together or none do — and that is what READ COMMITTED already gives.
	//
	// It is not, however, true that nothing else writes concurrently. This
	// pipeline is the only writer of commit_log and the only writer of
	// swap_events rows, but cmd/indexer also runs ConfidencePromoter in a
	// goroutine beside this one, on its own timer and in its own
	// transactions, and that promoter writes swap_events.confidence and
	// blocks.confidence for ranges this transaction may be touching at the
	// same moment. That concurrency is real and is exactly why the guard
	// against orphaning a finalized row is a predicate on the UPDATE itself
	// rather than a check-then-act — see store.MarkOrphaned's doc comment,
	// which is about this specific race and nothing else.
	txErr := p.store.WithTx(ctx, func(tx *sql.Tx) error {
		if ev != nil {
			from, to := ev.CommonAncestor+1, ev.OldTip
			n, err := p.store.MarkOrphaned(ctx, tx, from, to)
			if err != nil {
				return err
			}
			orphaned = n
			if _, err := store.RecordCommit(ctx, tx, "swap_events", "rollback", &from, &to, n); err != nil {
				return err
			}
			// The rollback above only tells the ledger what is no longer
			// true; every view window computed from the range it just
			// orphaned is now equally stale and has to be discarded rather
			// than served, or a query layer would keep answering with
			// numbers derived from an abandoned fork with nothing to signal
			// it. This runs after MarkOrphaned and in the same transaction:
			// see InvalidateAllOverlapping's doc comment in internal/views
			// for why the ordering doesn't change correctness here, and why
			// atomicity with the orphaning does.
			invalidated, err := views.InvalidateAllOverlapping(ctx, tx, from, to)
			if err != nil {
				return err
			}
			p.logger.Warn("reorg detected",
				"old_tip", ev.OldTip, "new_tip", ev.NewTip,
				"common_ancestor", ev.CommonAncestor, "depth", ev.Depth,
				"orphaned_rows", n, "invalidated_view_windows", invalidated)
		}

		if err := store.AppendBlock(ctx, tx, toStoreBlock(b)); err != nil {
			return err
		}

		inserted, restored = 0, 0
		for _, e := range events {
			ins, res, err := store.AppendSwapEvent(ctx, tx, e)
			if err != nil {
				return err
			}
			inserted += ins
			restored += res
		}

		from, to := b.Number, b.Number
		// A restore is a row this index already held, put back to canonical
		// because the fork it belongs to won again. It gets its own version
		// rather than being folded into the append, because replaying the
		// log has to reconstruct true state for every row: an append says
		// "+n rows that did not exist", a restore says "+n rows that did".
		// Counting a restore as an append double-counts rows the ledger
		// already had. It lands in this transaction, so the version and the
		// status change it describes commit together or not at all.
		if restored > 0 {
			if _, err := store.RecordCommit(ctx, tx, "swap_events", "restore", &from, &to, restored); err != nil {
				return err
			}
		}
		// No rows inserted, no append version. Either the block genuinely
		// carried no swaps, or this is a re-delivery of a height already
		// stored — and a commit_log row is permanent, so one claiming an
		// append that inserted nothing would misdescribe the ledger forever.
		if inserted == 0 {
			return nil
		}
		_, err := store.RecordCommit(ctx, tx, "swap_events", "append", &from, &to, inserted)
		return err
	})
	if txErr != nil {
		return p.failWithReorgInFlight(ev, fmt.Errorf("chain: pipeline: append block %d: %w", b.Number, txErr))
	}

	// Recorded only now the transaction has committed, and never inside the
	// closure above. Two reasons, both load-bearing:
	//
	//  1. A metric must never affect durability. p.metrics is instrumentation
	//     a human reads later, not a write this store depends on, so it must
	//     never gain the power to make OnBlock fail or retry.
	//  2. A transaction that rolls back must never be counted. Moving this
	//     block one line earlier -- inside WithTx's closure, even after its
	//     very last write -- would introduce exactly the defect class
	//     failWithReorgInFlight's doc comment forbids: a new way for
	//     something to go wrong between "the reorg was consumed" and "the
	//     reorg was durably persisted". It would also be a *silent* instance
	//     of that class, since a metrics call is not a return value anything
	//     here checks. TestPipeline_ReorgWriteFailureDoesNotIncrementMetrics
	//     would not catch that particular regression on its own -- its
	//     fixture fails inside MarkOrphaned's own upfront guard, before any
	//     write has happened at all, so nothing placed later in this branch,
	//     right or wrong, ever runs in that test. It is
	//     TestPipeline_ReorgWriteFailureAfterAWriteHaltsCleanly, whose
	//     fixture fails *after* MarkOrphaned has genuinely written inside
	//     the transaction, that would catch a metrics call (or any other
	//     code) drifting into this closure.
	//
	// orphaned is read even though it is only ever non-zero when ev != nil
	// (see the closure above): the guard is on ev, not on orphaned being
	// positive, because a reorg with zero orphaned rows is a real, if
	// unusual, outcome (CommonAncestor == OldTip) and still belongs in
	// ReorgsDetected.
	if ev != nil && p.metrics != nil {
		p.metrics.ReorgsDetected.WithLabelValues(metrics.DepthBucket(ev.Depth)).Inc()
		p.metrics.RowsOrphaned.Add(float64(orphaned))
	}

	// Logged only now the transaction has committed. Inside it this claimed
	// rows were restored while the write could still roll back, which left
	// the operator log asserting a durable-sounding change that never
	// happened.
	if restored > 0 {
		p.logger.Info("restored orphaned swap rows to canonical",
			"block", b.Number, "hash", b.Hash, "rows", restored)
	}

	// Committed. From here the reorg is durable, so an error is once again
	// just an error.
	if ev != nil {
		return p.OnReorg(ctx, *ev)
	}
	return nil
}

// failWithReorgInFlight is the single exit for every failure that happens
// after CheckAncestor has handed back a ReorgEvent and before that event is
// durably recorded.
//
// A ReorgEvent is once-only. Producing one already recorded the new block
// in the detector's ring and dropped the abandoned fork's entries from it,
// so redelivering the same head returns (nil, nil) — see the CONTRACT FOR
// THE CALLER comment in reorg.go. Any early return in this window
// therefore does not fail the block, it *destroys the reorg*: the next
// head appends the new fork onto an index that still calls the old fork
// canonical, no rollback is ever written, and nothing downstream can tell.
//
// So the rule is uniform and deliberately not per-error-kind. It does not
// matter whether the cause was a decode failure, a write failure or
// anything a later change adds between those two points: while a reorg is
// in flight, an exit that does not persist it halts. With no reorg in
// flight the identical failure is an ordinary retryable error, because the
// block can simply be redelivered and re-derived.
func (p *Pipeline) failWithReorgInFlight(ev *ReorgEvent, cause error) error {
	if ev == nil {
		return cause
	}
	return p.halt(fmt.Errorf(
		"reorg at block %d (common ancestor %d, depth %d) could not be persisted and cannot be replayed: %w",
		ev.NewTip, ev.CommonAncestor, ev.Depth, cause))
}

// reject returns cause for a block that contradicts the blocks recorded above a
// hole, and recovers once the same height has been rejected for long enough.
//
// Either the node is lagging, and asking again on the next head is enough, or
// the chain reorganized again before the hole was refilled, and the recorded
// blocks above it are the wrong ones: then every correct answer is rejected
// too, forever. Nothing in the block tells the two apart, so time does.
//
// Recovery is Resume, exactly what a restart would run. It is safe when the
// guess was wrong: the discarded blocks are fetched again and their swap rows
// restored, and a losing block accepted meanwhile is replaced through the
// ordinary reorg path once the node catches up. The block itself is still
// refused, so the next head fetches from the new resume point.
func (p *Pipeline) reject(ctx context.Context, b *Block, cause error) error {
	if p.rejections == 0 || p.rejectedHeight != b.Number {
		p.rejectedHeight, p.rejections, p.rejectedSince = b.Number, 0, nowFunc()
	}
	p.rejections++
	if p.rejections < recoverAfterRejections || nowFunc().Sub(p.rejectedSince) < recoverAfter {
		return cause
	}

	p.logger.Warn("recorded history keeps contradicting the node; recovering from the store",
		"block", b.Number, "rejections", p.rejections, "err", cause)
	resumeAt, _, err := p.Resume(ctx)
	if err != nil {
		return fmt.Errorf("chain: pipeline: recover at block %d: %w", b.Number, err)
	}
	p.rejections = 0
	if p.onRecover != nil {
		p.onRecover(resumeAt)
	}
	return cause
}

// decodeSwapLogs decodes every Swap log in a block, skipping logs that
// are not Swap events and failing on any that claims to be one but
// cannot be decoded.
func decodeSwapLogs(b *Block, logs []Log) ([]*store.SwapEvent, error) {
	out := make([]*store.SwapEvent, 0, len(logs))
	for _, l := range logs {
		e, err := decodeSwapLog(b, l)
		if err != nil {
			return nil, fmt.Errorf("log %d: %w", l.LogIndex, err)
		}
		if e != nil {
			out = append(out, e)
		}
	}
	return out, nil
}

// OnReorg announces a reorg to observers. OnBlock calls it itself, after
// the rollback has committed, so nothing downstream ever hears about a
// reorg that isn't already durable.
func (p *Pipeline) OnReorg(ctx context.Context, ev ReorgEvent) error {
	p.mu.Lock()
	observers := append([]func(ReorgEvent){}, p.reorgObservers...)
	p.mu.Unlock()

	for _, fn := range observers {
		fn(ev)
	}
	return nil
}

// Resume reports the height ingestion should continue *after*, replaces the
// detector's in-memory ring with recorded history, and returns
// (0, "", nil) on a first-ever start. Callers pass the returned height to
// Ingestor.SeedCursor. It runs at startup, and again in process when the
// recorded blocks above a hole turn out to be wrong (see reject).
//
// This is the recovery path, and everything it needs comes from the store,
// because the store is the only thing that survives a crash. The detector's
// ring is memory-only; so is any pending rewind. What makes recorded
// history sufficient is that the sink writes a height's block row and its
// swap rows in one transaction, and a reorg rollback deletes the abandoned
// fork's block rows in that same transaction. So a block row present means
// that height is fully ingested, and a missing one means it is not —
// whatever killed the process.
//
// The resume point is therefore store.ResumePoint (the end of the
// contiguous run of block rows), not the maximum height. After a rollback
// those differ, and the difference is exactly the range that still needs
// re-ingesting: a reorg at common ancestor 3 that wrote a new tip at 5
// leaves 1,2,3,_,5', where resuming from 5 would step over height 4
// forever.
//
// # Recovery restores the invariant, it does not assume it
//
// Naming a resume point only *declares* that everything above it is
// un-ingested. Resume then has to make that true, which is why it discards
// whatever is recorded above: orphaning those swap rows, deleting those
// blocks rows, and recording the whole thing as one rollback version — all
// in the same transaction that reads the resume point.
//
// Skipping that step is not a tidiness question, it silently corrupts the
// index on the ordinary sequence reorg → crash → reorg, with a
// well-behaved node. History reads 1,2,3,_,5b; re-ingestion refills height
// 4, then re-appends height 5, where AppendBlock's
// ON CONFLICT (block_number) DO NOTHING preserves the abandoned fork's row
// instead of replacing it. Nothing else ever writes blocks, so 5b stays
// wedged between two blocks of the chain that beat it — forever, and
// invisibly: block_number has no gap, no reorg is detected, and the swap
// rows at that height end up canonical on two different forks at once.
// Contiguity was being checked and never restored.
//
// Discarding a *correct* row above the hole (the new tip a rollback just
// wrote) is deliberate over-reach. Nothing above the first hole can be
// verified — by definition it does not link to anything below — and
// re-ingesting a height costs one round trip, while trusting one wrongly
// costs an index nobody can audit.
//
// The ring is then reseeded with a full lookback window of real blocks
// rather than a single row. One entry lets the ancestor walk compare
// exactly one height and then leaves it with nothing to read a step
// further down, so any reorg deeper than one block would fail with
// "nothing recorded" and halt — and since a halt is a common reason to be
// restarting, that would wedge on the same head every time. blocks already
// stores parent_hash, so this is one query and no network call.
func (p *Pipeline) Resume(ctx context.Context) (uint64, string, error) {
	// Resume writes — the discard below orphans rows and records a version —
	// so it owes the same refusal every other write path owes. A halted
	// pipeline is one whose index can no longer be proven consistent, and
	// recovery deciding what to throw away on the strength of that index is
	// exactly what must not happen next.
	if err := p.Halted(); err != nil {
		return 0, "", err
	}

	var number uint64
	var hash string
	var window []store.Block
	discardedFrom, discardedTo, discardedRows := uint64(0), uint64(0), 0
	discardedWindows := 0

	err := p.store.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		number, hash, err = p.store.ResumePoint(ctx, tx)
		if err != nil || hash == "" {
			return err
		}

		// "Live" is the load-bearing word, and it is what makes restarting
		// twice differ from restarting once. A discard orphans swap rows
		// rather than deleting them, so asking "is anything *recorded*
		// above the resume point" would keep answering yes forever, and
		// every restart would roll the same range back again and write
		// another permanent commit_log row describing a rollback that did
		// not happen. Asking "is anything up there still claiming to be
		// current" is a question the discard actually answers, so the
		// second call finds nothing to do.
		top, any, err := p.store.HighestLiveHeight(ctx, tx)
		if err != nil {
			return err
		}
		if any && top > number {
			// MarkOrphaned does both halves: it relabels the swap rows and
			// deletes the blocks rows, and it refuses the whole range if a
			// finalized row is in it — which for this range would mean a
			// hole in history *below* finalized data, an anomaly no
			// recovery should paper over.
			discardedFrom, discardedTo = number+1, top
			discardedRows, err = p.store.MarkOrphaned(ctx, tx, discardedFrom, discardedTo)
			if err != nil {
				return err
			}
			if _, err := store.RecordCommit(ctx, tx, "swap_events", "rollback",
				&discardedFrom, &discardedTo, discardedRows); err != nil {
				return err
			}
			// Same reasoning as the reorg path in OnBlock: everything just
			// discarded above the resume point is unverifiable history, so
			// any view window computed from it is unverifiable too. Without
			// this, a crash that lands between a discard committing and a
			// view refresh noticing would leave view_output quietly serving
			// numbers derived from a range this store no longer even claims
			// happened.
			discardedWindows, err = views.InvalidateAllOverlapping(ctx, tx, discardedFrom, discardedTo)
			if err != nil {
				return err
			}
		}

		// maxLookback+1 entries so a fork whose common ancestor sits
		// exactly a full window below the tip is still resolvable — the
		// same span RecordBlock retains.
		window, err = p.store.RecentBlocks(ctx, tx, number, p.detector.maxLookback+1)
		return err
	})
	if err != nil {
		// A finalized row inside the range recovery must clear means
		// history has a hole *below* data the chain has promised is
		// permanent. Nothing can resolve that automatically: orphaning
		// across it is forbidden, and skipping it would leave a silent gap.
		// Every restart would otherwise fail here identically with only an
		// exit code to show for it, so halt instead — that fires the
		// operator hook, which is the one channel that reaches a human.
		if errors.Is(err, store.ErrFinalizedInRange) {
			return 0, "", p.halt(fmt.Errorf(
				"recovery cannot clear the range above resume point %d because it contains finalized rows; "+
					"history has a hole below finalized data and needs a human: %w", number, err))
		}
		return 0, "", fmt.Errorf("chain: pipeline: resume: %w", err)
	}
	// Whatever the ring held above the resume point has just been discarded.
	p.detector.reset()
	if hash == "" {
		p.logger.Info("no recorded chain history; starting from the first head seen")
		return 0, "", nil
	}
	if discardedTo > 0 {
		p.logger.Warn("discarded unverifiable history above the resume point",
			"from", discardedFrom, "to", discardedTo, "orphaned_rows", discardedRows,
			"invalidated_view_windows", discardedWindows)
	}

	for i := range window {
		p.detector.RecordBlock(&Block{
			Number:     window[i].Number,
			Hash:       window[i].Hash,
			ParentHash: window[i].ParentHash,
			Timestamp:  window[i].Timestamp,
		})
	}

	p.logger.Info("resuming from recorded chain history",
		"block", number, "hash", hash, "reseeded_blocks", len(window))
	return number, hash, nil
}

// toStoreBlock converts a chain block into the store's own block type.
// The store package must not import chain, so this conversion is the
// boundary between "how we see the chain" and "how we persist it".
func toStoreBlock(b *Block) *store.Block {
	return &store.Block{
		Number:     b.Number,
		Hash:       b.Hash,
		ParentHash: b.ParentHash,
		Timestamp:  b.Timestamp,
	}
}

// swapEventABI is the parsed Uniswap V3 Swap event definition, used to
// decode the non-indexed half of a Swap log:
//
//	Swap(address indexed sender, address indexed recipient,
//	     int256 amount0, int256 amount1, uint160 sqrtPriceX96,
//	     uint128 liquidity, int24 tick)
//
// Decoding through go-ethereum's abi package rather than slicing the byte
// array by hand is what gets the signed fields right. amount0/amount1 are
// int256 and tick is int24, all stored as 32-byte two's-complement words:
// a hand-rolled reader that forgets the sign bit turns a -107586862949846172
// swap into a ~1.16e77 one, which is a plausible-looking number that no
// downstream check would flag.
var swapEventABI = mustParseSwapEvent()

func mustParseSwapEvent() abi.Event {
	const def = `[{"type":"event","name":"Swap","anonymous":false,"inputs":[
		{"indexed":true,"name":"sender","type":"address"},
		{"indexed":true,"name":"recipient","type":"address"},
		{"indexed":false,"name":"amount0","type":"int256"},
		{"indexed":false,"name":"amount1","type":"int256"},
		{"indexed":false,"name":"sqrtPriceX96","type":"uint160"},
		{"indexed":false,"name":"liquidity","type":"uint128"},
		{"indexed":false,"name":"tick","type":"int24"}]}]`

	parsed, err := abi.JSON(strings.NewReader(def))
	if err != nil {
		panic(fmt.Sprintf("chain: parsing the Swap event ABI: %v", err))
	}
	ev, ok := parsed.Events["Swap"]
	if !ok {
		panic("chain: the Swap event ABI has no Swap event")
	}
	// The ABI above and the SwapEventTopic constant describe the same
	// event two different ways; keccak256 of the signature derived from
	// the ABI must equal the constant we filter eth_getLogs on. Checking
	// it here means a typo in either can never silently produce a decoder
	// that is filtering for one event and unpacking another.
	if got := ev.ID.Hex(); !strings.EqualFold(got, SwapEventTopic) {
		panic(fmt.Sprintf("chain: Swap ABI hashes to %s but SwapEventTopic is %s", got, SwapEventTopic))
	}
	return ev
}

// swapDataLen is the exact size of a Swap log's non-indexed payload: five
// 32-byte ABI words (amount0, amount1, sqrtPriceX96, liquidity, tick).
const swapDataLen = 5 * 32

// decodeSwapLog turns a raw log into a storable SwapEvent.
//
// It returns (nil, nil) for a log that simply isn't a Swap event — a V3
// pool also emits Mint, Burn and Collect, and skipping those is normal.
// Anything that claims to be a Swap but cannot be decoded returns an
// error instead: dropping a malformed swap silently would lose real
// trading data with nothing ever failing.
func decodeSwapLog(b *Block, l Log) (*store.SwapEvent, error) {
	if !strings.EqualFold(l.Topics[0], SwapEventTopic) {
		return nil, nil
	}
	if l.Topics[1] == "" {
		return nil, fmt.Errorf("chain: swap log has no indexed sender topic")
	}
	if len(l.Data) != swapDataLen {
		return nil, fmt.Errorf("chain: swap log data is %d bytes, want %d", len(l.Data), swapDataLen)
	}

	values, err := swapEventABI.Inputs.Unpack(l.Data)
	if err != nil {
		return nil, fmt.Errorf("chain: unpacking swap log: %w", err)
	}
	if len(values) != 5 {
		return nil, fmt.Errorf("chain: swap log unpacked to %d values, want 5", len(values))
	}

	nums := make([]*big.Int, 5)
	for i, v := range values {
		n, ok := v.(*big.Int)
		if !ok {
			return nil, fmt.Errorf("chain: swap log field %d decoded as %T, want *big.Int", i, v)
		}
		nums[i] = n
	}

	tick, err := toInt24(nums[4])
	if err != nil {
		return nil, err
	}

	return &store.SwapEvent{
		BlockNumber:    b.Number,
		BlockHash:      b.Hash,
		ParentHash:     b.ParentHash,
		BlockTimestamp: b.Timestamp,
		LogIndex:       uint32(l.LogIndex),
		TxHash:         l.TxHash,
		// Addresses are normalized to their checksummed 20-byte form. The
		// pool arrives as a plain hex string and the sender as a 32-byte
		// left-padded topic, so without this the same address could be
		// stored two different ways and never match itself in a query.
		Pool:   common.HexToAddress(l.Address).Hex(),
		Sender: common.HexToAddress(l.Topics[1]).Hex(),
		// NUMERIC columns travel as decimal strings, never float: amount0,
		// amount1, sqrtPriceX96 and liquidity all routinely exceed the 53
		// bits of mantissa a float64 has, so any float round trip would
		// silently round real trade sizes.
		Amount0:   nums[0].String(),
		Amount1:   nums[1].String(),
		SqrtPX96:  nums[2].String(),
		Liquidity: nums[3].String(),
		Tick:      tick,
	}, nil
}

// toInt24 narrows a decoded tick to the int32 the schema stores, refusing
// anything outside int24's range. Uniswap V3 ticks are int24 by
// definition, so a value outside it means the payload was not the Swap
// event we think it was.
func toInt24(v *big.Int) (int32, error) {
	const minInt24, maxInt24 = -8388608, 8388607
	if !v.IsInt64() {
		return 0, fmt.Errorf("chain: swap log tick %s is out of int24 range", v)
	}
	n := v.Int64()
	if n < minInt24 || n > maxInt24 {
		return 0, fmt.Errorf("chain: swap log tick %d is out of int24 range", n)
	}
	return int32(n), nil
}
