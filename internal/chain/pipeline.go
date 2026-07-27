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

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"

	"miniedge/blockchain/internal/store"
)

// ErrPipelineHalted wraps every error a halted Pipeline returns, so a
// caller can tell "this one block failed, try again" apart from "this
// indexer has stopped and needs a human" with errors.Is instead of by
// inspecting message text.
var ErrPipelineHalted = errors.New("chain: pipeline halted")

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

// OnBlock records one block, resolving any chain reorganization it implies
// first.
//
// The block's own row gets no commit_log entry. commit_log versions the
// swap_events ledger — that is what 'append' and 'rollback' rows describe,
// and what replaying them in version_id order reconstructs. blocks is
// chain metadata that drives reorg handling and confidence promotion, not
// a versioned dataset, so a version per block would add a row per height
// that describes no change to the data anyone queries.
func (p *Pipeline) OnBlock(ctx context.Context, b *Block) error {
	if err := p.Halted(); err != nil {
		return err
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
			// The fork is deeper than the detector's lookback window, or
			// recorded history has a hole below the fork point. Either way
			// there is no proven divergence point, and orphaning a guessed
			// range would corrupt the index in a way nothing downstream
			// could detect. Stop and alert.
			return p.halt(fmt.Errorf("unrecoverable reorg at block %d: %w", b.Number, err))
		default:
			// ErrFetchBlock and anything else: the detector rejected the
			// block *before* recording it or touching its ring, so its
			// state is exactly as it was. Redelivering this head re-derives
			// the same answer, which makes this a retry, not a stop.
			return fmt.Errorf("chain: pipeline: reorg check for block %d: %w", b.Number, err)
		}
	}

	// One transaction. The orphaning and the commit_log row that versions
	// it must land together or not at all: rows orphaned with no recorded
	// version leave the ledger's history lying about what happened, and a
	// version with nothing orphaned claims a rollback that never occurred.
	// The new block's own row joins them because a reorg's ReorgEvent
	// cannot be replayed — see the type comment — so the write that
	// resolves it gets exactly one attempt.
	txErr := p.store.WithTx(ctx, func(tx *sql.Tx) error {
		if ev != nil {
			from, to := ev.CommonAncestor+1, ev.OldTip
			n, err := p.store.MarkOrphaned(ctx, tx, from, to)
			if err != nil {
				return err
			}
			if _, err := store.RecordCommit(ctx, tx, "swap_events", "rollback", &from, &to, n, nil); err != nil {
				return err
			}
			p.logger.Warn("reorg detected",
				"old_tip", ev.OldTip, "new_tip", ev.NewTip,
				"common_ancestor", ev.CommonAncestor, "depth", ev.Depth,
				"orphaned_rows", n)
		}
		return store.AppendBlock(ctx, tx, toStoreBlock(b))
	})
	if txErr != nil {
		if ev != nil {
			return p.halt(fmt.Errorf(
				"reorg at block %d could not be persisted and cannot be replayed: %w", b.Number, txErr))
		}
		return fmt.Errorf("chain: pipeline: append block %d: %w", b.Number, txErr)
	}

	if ev != nil {
		return p.OnReorg(ctx, *ev)
	}
	return nil
}

// OnLog decodes one Uniswap V3 Swap log and appends it to swap_events,
// together with the commit_log row that versions the append.
//
// A log that is already stored inserts nothing (swap_events is keyed by
// block_hash + log_index) and therefore records no version either: a
// commit_log row is permanent, so a version claiming an append that
// changed no rows would misdescribe the ledger forever.
func (p *Pipeline) OnLog(ctx context.Context, b *Block, l Log) error {
	if err := p.Halted(); err != nil {
		return err
	}

	e, err := decodeSwapLog(b, l)
	if err != nil {
		return fmt.Errorf("chain: pipeline: block %d log %d: %w", b.Number, l.LogIndex, err)
	}
	if e == nil {
		return nil // not a Swap event; nothing to store
	}

	return p.store.WithTx(ctx, func(tx *sql.Tx) error {
		n, err := store.AppendSwapEvent(ctx, tx, e)
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
		from, to := e.BlockNumber, e.BlockNumber
		_, err = store.RecordCommit(ctx, tx, "swap_events", "append", &from, &to, n, nil)
		return err
	})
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

// Resume reports the block ingestion should continue from and reseeds the
// detector's in-memory ring with it, returning (0, "", nil) on a
// first-ever start.
//
// This is the recovery path, and it reads the store rather than the
// detector on purpose. The ring is memory-only, so a restart loses it
// entirely; more subtly, a reorg the sink failed to persist is gone from
// the ring too, because CheckAncestor prunes the abandoned fork before it
// returns. The store is the only thing that survives both. It also lands
// in the right place by construction: MarkOrphaned deletes the abandoned
// fork's blocks rows in the same transaction as the orphaning, so once a
// rollback has committed, LastKnownBlock *is* the common ancestor and
// resuming from it re-ingests the new canonical chain.
//
// Reseeding needs the resume block's parent hash, which the store's
// LastKnownBlock does not carry, so the block is re-fetched by hash from
// the chain. That fetch is best-effort: if it fails, the detector simply
// cold-starts, which costs one unverified block rather than a failed
// startup.
func (p *Pipeline) Resume(ctx context.Context) (uint64, string, error) {
	var number uint64
	var hash string
	err := p.store.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		number, hash, err = p.store.LastKnownBlock(ctx, tx)
		return err
	})
	if err != nil {
		return 0, "", fmt.Errorf("chain: pipeline: resume: %w", err)
	}
	if hash == "" {
		return 0, "", nil
	}

	// Reaching into the detector's fetcher rather than holding a second
	// one is deliberate: reseeding must ask the same node the detector
	// will later walk, or the ring could be seeded from a view of the
	// chain the walk cannot reproduce. Both types live in package chain,
	// so this stays an internal detail.
	if fetcher := p.detector.fetcher; fetcher != nil {
		b, ferr := fetcher.BlockByHash(ctx, hash)
		switch {
		case ferr != nil:
			p.logger.Warn("could not reseed reorg detector; first block after resume is unverified",
				"block", number, "hash", hash, "err", ferr)
		case b == nil || b.Hash != hash || b.Number != number:
			p.logger.Warn("resume block failed its provenance check; detector not reseeded",
				"block", number, "hash", hash)
		default:
			p.detector.RecordBlock(b)
		}
	}

	p.logger.Info("resuming from stored chain history", "block", number, "hash", hash)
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
