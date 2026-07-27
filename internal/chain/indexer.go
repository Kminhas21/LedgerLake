package chain

import (
	"context"
	"fmt"
	"log/slog"

	"miniedge/blockchain/internal/store"
)

// Indexer is the assembled application: an Ingestor following Base, a
// ReorgDetector deciding what each block means for recorded history, and a
// Pipeline writing the answer to Postgres.
//
// It exists so the wiring between those three lives in one tested place
// rather than in a main() nobody can run in a test. The wiring is small
// but every line of it is load-bearing, and getting any of it wrong fails
// quietly: skip the resume and a restart re-ingests from the first head it
// sees, leaving whatever the crash interrupted unfilled; skip the rewind
// hookup and a reorg is rolled back but its replacement blocks are never
// fetched.
type Indexer struct {
	Ingestor *Ingestor
	Pipeline *Pipeline

	store  *store.Store
	logger *slog.Logger
}

// NewIndexer wires the three components together.
//
// client and fetcher are separate parameters because they are separate
// capabilities — following heads over a subscription, and asking for one
// specific block by hash — even though a single *Client satisfies both and
// production passes it for both. Keeping them apart is what lets a test
// drive the whole assembly against fakes.
//
// lookback <= 0 takes NewReorgDetector's 64-block default.
func NewIndexer(s *store.Store, client RPCClient, fetcher BlockFetcher, poolAddr string, lookback int, logger *slog.Logger) *Indexer {
	if logger == nil {
		logger = slog.Default()
	}

	pipeline := NewPipeline(s, NewReorgDetector(fetcher, lookback), logger)
	ingestor := NewIngestor(client, pipeline, poolAddr, logger)

	// A resolved reorg has deleted the abandoned fork's block rows, so the
	// heights it covered need fetching again. Moving the ingestor's cursor
	// back to the common ancestor is what turns them back into a gap its
	// ordinary backfill fills in.
	pipeline.WatchReorgs(func(ev ReorgEvent) {
		ingestor.RewindTo(ev.CommonAncestor)
	})

	return &Indexer{Ingestor: ingestor, Pipeline: pipeline, store: s, logger: logger}
}

// Run resumes from recorded history and then follows the chain until ctx
// is cancelled or the pipeline halts.
//
// Resuming first is the whole point. The store knows the highest height
// below which history has no holes; seeding the ingestor's cursor with it
// makes the first head that arrives backfill everything in between,
// including any range a crash left half-ingested or a reorg emptied out.
// Without it a restarted indexer treats whatever head shows up next as the
// start of its history and never looks back.
func (ix *Indexer) Run(ctx context.Context) error {
	resumeAt, hash, err := ix.Pipeline.Resume(ctx)
	if err != nil {
		return fmt.Errorf("chain: indexer: resume: %w", err)
	}
	if resumeAt > 0 {
		ix.Ingestor.SeedCursor(resumeAt)
		ix.logger.Info("indexer resuming", "after_block", resumeAt, "hash", hash)
	}
	return ix.Ingestor.Run(ctx)
}
