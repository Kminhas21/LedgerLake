package chain

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"time"

	"miniedge/blockchain/internal/metrics"
	"miniedge/blockchain/internal/store"
)

// DefaultPromotionInterval is how often cmd/indexer polls the connected
// node's safe/finalized tags when PROMOTION_INTERVAL is unset.
//
// Finality moves far slower than heads: on Base the finalized tag follows
// L1 finality and typically lags the chain tip by minutes, not seconds, so
// polling it on every new head the way ingestion follows heads would be
// almost entirely wasted RPC calls. A promotion pass is also fully
// idempotent (see store.PromoteConfidence's monotonic guards), so polling
// less often than the tags actually move costs nothing but a delay in when
// rows reach their true tier -- there is no correctness reason to poll
// aggressively, only a responsiveness one, and one minute is generous
// relative to a lag measured in minutes.
const DefaultPromotionInterval = 1 * time.Minute

// TagFetcher is the subset of *Client the confidence promoter depends on:
// asking the connected node what its own "safe" and "finalized" tags
// currently point at, and which block it has at a height below them. A dedicated interface, mirroring BlockFetcher and
// RPCClient's own pattern elsewhere in this package, lets
// ConfidencePromoter's tests drive it against a fake node instead of a
// live Base RPC endpoint.
type TagFetcher interface {
	BlockByTag(ctx context.Context, tag BlockTag) (*Block, error)
	BlockByNumber(ctx context.Context, n uint64) (*Block, error)
}

var _ TagFetcher = (*Client)(nil)

// ConfidencePromoter periodically asks the connected node for its own
// "safe" and "finalized" block tags and advances swap_events/blocks
// confidence tiers in Postgres to match — see store.PromoteConfidence for
// the SQL and its monotonic, canonical-only guards.
//
// # Anchored on a hash, not a height
//
// The store can hold a losing fork without knowing it: after a restart, the
// first pass runs before any head has revealed a reorg that happened while the
// indexer was down. Promoting that fork by height would finalize it, and a
// finalized row can never be orphaned, so the pipeline would halt on every
// start. Each tier is therefore promoted only from a stored block whose hash
// the node confirms. A tier with no such block is skipped and logged; the
// pass after ingestion has resolved the reorg picks it up.
//
// # Watermarks, not a confirmation count
//
// This deliberately does not derive "safe"/"finalized" from a hardcoded
// N-blocks-behind-the-tip heuristic. The safe and finalized tags are the
// connected node's own statement about what it will not reorg — exactly
// the signal this system should defer to, rather than this codebase
// guessing at someone else's consensus. Base is an OP-Stack chain and both
// tags are documented as supported; a live pass against Base mainnet
// confirmed it, returning safe 49694144 and finalized 49693581 against a
// latest of 49694169 and promoting 27 blocks / 1 swap event to 'safe'. See
// Client.BlockByTag's doc comment for what happens if a node does not
// support a tag: this promoter fails the whole pass loudly rather than
// falling back to any other watermark. That branch is proven against a
// scripted TagFetcher, not live — it needs a node missing a tag.
//
// # Never fatal to ingestion
//
// A promotion pass failing must never stop cmd/indexer from following the
// chain — ingestion is the critical path, promotion is catch-up work that
// the next tick retries. Run, below, is where that contract lives: it logs
// a failed pass and keeps ticking rather than returning an error the
// caller might propagate into a fatal exit.
type ConfidencePromoter struct {
	store   *store.Store
	fetcher TagFetcher
	logger  *slog.Logger
	metrics *metrics.IndexerMetrics

	// Each is set once its tier has been anchored. Until then skipping that
	// tier is expected: a fresh database starts above the node's tags.
	safeAnchored, finalizedAnchored bool
}

// NewConfidencePromoter builds a ConfidencePromoter. A nil logger falls
// back to slog.Default(), the same contract NewPipeline/NewIndexer use.
func NewConfidencePromoter(s *store.Store, fetcher TagFetcher, logger *slog.Logger) *ConfidencePromoter {
	if logger == nil {
		logger = slog.Default()
	}
	return &ConfidencePromoter{store: s, fetcher: fetcher, logger: logger}
}

// SetMetrics wires m into the promoter so a successful pass records the
// safe/finalized heights it just promoted against. Optional, same
// instrumentation-is-never-required contract as Pipeline.SetMetrics /
// Ingestor.SetMetrics — every write through it is guarded by a nil check.
func (p *ConfidencePromoter) SetMetrics(m *metrics.IndexerMetrics) {
	p.metrics = m
}

// RunPromotion performs exactly one promotion pass: fetch both tags, pick
// the block that anchors each, then advance confidence tiers for both tables in
// a single transaction so they can never disagree about a height.
//
// It returns an error rather than swallowing one — Run below is what
// decides a failed pass must not be fatal to the caller; this method gives
// a direct caller (a test, cmd/indexer's wiring, a future manual trigger)
// the real cause. Fetching the safe tag before the finalized one and
// returning immediately if either fails means a partial pair — one real
// tag and one guessed or defaulted value — is never handed to
// store.PromoteConfidence: a failure here promotes nothing at all this
// pass, not a fallback based on whichever tag happened to resolve.
func (p *ConfidencePromoter) RunPromotion(ctx context.Context) error {
	safeBlock, err := p.fetcher.BlockByTag(ctx, SafeTag)
	if err != nil {
		return fmt.Errorf("chain: confidence promotion: fetch safe tag: %w", err)
	}
	finalizedBlock, err := p.fetcher.BlockByTag(ctx, FinalizedTag)
	if err != nil {
		return fmt.Errorf("chain: confidence promotion: fetch finalized tag: %w", err)
	}

	// The highest height with no hole below it. Rows above a hole are about to
	// be discarded or refilled, so promotion never looks past it.
	var top uint64
	err = p.store.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		top, err = store.PromotionTop(ctx, tx)
		return err
	})
	if err != nil {
		return fmt.Errorf("chain: confidence promotion: %w", err)
	}
	safe, err := p.anchor(ctx, safeBlock, top)
	if err != nil {
		return err
	}
	finalized, err := p.anchor(ctx, finalizedBlock, top)
	if err != nil {
		return err
	}

	var result store.PromotionResult
	err = p.store.WithTx(ctx, func(tx *sql.Tx) error {
		var err error
		result, err = store.PromoteConfidence(ctx, tx, safe, finalized)
		return err
	})
	if err != nil {
		return fmt.Errorf("chain: confidence promotion: safe=%d finalized=%d: %w",
			safeBlock.Number, finalizedBlock.Number, err)
	}
	for _, tier := range []struct {
		name     string
		anchored bool
		ever     *bool
		anchor   store.Anchor
	}{
		{"safe", result.SafeAnchored, &p.safeAnchored, safe},
		{"finalized", result.FinalizedAnchored, &p.finalizedAnchored, finalized},
	} {
		if tier.anchored {
			*tier.ever = true
			continue
		}
		level := slog.LevelInfo
		if *tier.ever {
			level = slog.LevelWarn
		}
		p.logger.Log(ctx, level, "confidence promotion skipped: the store does not hold the node's block",
			"tier", tier.name, "block", tier.anchor.Number, "node_hash", tier.anchor.Hash)
	}

	if result.StoppedAbove > 0 {
		p.logger.Warn("confidence promotion stopped at a block that does not link to the one below; older blocks stay unfinalized",
			"block", result.StoppedAbove)
	}

	// Recorded only after the transaction has committed — the same
	// after-commit placement every other metric in this package follows
	// (see Pipeline.OnBlock's doc comment on ReorgsDetected/RowsOrphaned):
	// a metric must never claim a promotion that could still roll back.
	if p.metrics != nil {
		p.metrics.ConfidenceSafeHeight.Set(float64(safeBlock.Number))
		p.metrics.ConfidenceFinalizedHeight.Set(float64(finalizedBlock.Number))
	}

	p.logger.Info("confidence promotion pass complete",
		"safe_height", safeBlock.Number, "finalized_height", finalizedBlock.Number,
		"blocks_to_safe", result.BlocksPromotedToSafe,
		"blocks_to_finalized", result.BlocksPromotedToFinalized,
		"swap_events_to_safe", result.SwapEventsPromotedToSafe,
		"swap_events_to_finalized", result.SwapEventsPromotedToFinalized)
	return nil
}

// anchor picks the block to promote a tier from: the tag itself, or the node's
// block at top, the highest usable stored height, while the store is behind.
func (p *ConfidencePromoter) anchor(ctx context.Context, tag *Block, top uint64) (store.Anchor, error) {
	b := tag
	if top > 0 && tag.Number > top { // top is 0 for an empty store, where nothing can match
		var err error
		if b, err = p.fetcher.BlockByNumber(ctx, top); err != nil {
			return store.Anchor{}, fmt.Errorf("chain: confidence promotion: fetch block %d: %w", top, err)
		}
	}
	return store.Anchor{Number: b.Number, Hash: b.Hash}, nil
}

// Run polls RunPromotion on interval until ctx is cancelled, then returns.
// interval <= 0 takes DefaultPromotionInterval.
//
// A pass that fails is logged and the loop continues. This is the whole
// reason promotion runs on its own schedule rather than inline with
// ingestion (see cmd/indexer/main.go's wiring): ingestion is the critical
// path, promotion is catch-up work, and a transient RPC or database error
// here must never be allowed to stop the indexer or be mistaken for one
// that should. The next tick retries with fresh tag values — nothing about
// a failed pass is remembered or needs to be, since store.PromoteConfidence
// is idempotent and monotonic.
func (p *ConfidencePromoter) Run(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = DefaultPromotionInterval
	}

	// An initial pass right away, rather than waiting out the first full
	// interval, means a freshly started indexer does not sit at 'unsafe'
	// for up to a whole interval before promotion has ever run once.
	if err := p.RunPromotion(ctx); err != nil && ctx.Err() == nil {
		p.logger.Error("confidence promotion failed; will retry next tick", "err", err)
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := p.RunPromotion(ctx); err != nil && ctx.Err() == nil {
				p.logger.Error("confidence promotion failed; will retry next tick", "err", err)
			}
		}
	}
}
