// Command indexer follows Base mainnet and indexes one Uniswap V3 pool's
// Swap events into Postgres with Delta-Lake-style versioning.
//
// All configuration comes from environment variables — there is no config
// file — so the same binary runs unchanged in every environment:
//
// The database must have migrations 001-004 applied before the indexer will
// start: it checks at startup rather than discovering it mid-reorg. 005 only
// adds performance indexes and is not checked; see the README.
//
//	DATABASE_URL   Postgres DSN (required)
//	BASE_WS_URL    Base mainnet WebSocket RPC endpoint (required)
//	BASE_HTTP_URL  Base mainnet HTTP RPC endpoint (required)
//	POOL_ADDRESS   pool to index (default: the WETH/USDC 0.05% pool)
//	REORG_LOOKBACK how many blocks of history to keep for reorg
//	               resolution (default 640, about 2 minutes at Base's
//	               roughly five blocks a second)
//	METRICS_ADDR   address the Prometheus /metrics listener binds to
//	               (default :9100). This binary runs no other HTTP server,
//	               so without this listener its own metrics — reorgs
//	               detected, rows orphaned, ingestion lag — are produced
//	               but never scrapable.
//	PROMOTION_INTERVAL  how often to poll the connected node's safe/finalized
//	               tags and advance confidence tiers (default 1m; accepts
//	               any time.ParseDuration string, e.g. "30s", "5m"). Runs on
//	               its own schedule, separate from ingestion — see
//	               internal/chain.ConfidencePromoter's doc comment.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"miniedge/blockchain/internal/chain"
	"miniedge/blockchain/internal/metrics"
	"miniedge/blockchain/internal/store"
)

// defaultPool is the Base mainnet WETH/USDC 0.05% Uniswap V3 pool.
const defaultPool = "0xd0b53d9277642d899df5c87a3966a349a798f224"

// defaultMetricsAddr is where the /metrics listener binds when
// METRICS_ADDR is unset. Distinct from cmd/api's default :8080 so both
// binaries can run on one host without a collision.
const defaultMetricsAddr = ":9100"

// metricsBindGrace bounds how long run() waits, right after launching the
// metrics listener, to find out whether it actually bound. metrics.Serve
// gives no explicit "bound OK" signal (see its own doc comment —
// ListenAndServe blocks until Shutdown or failure, full stop), so a short
// quiet window is the loudest signal available without changing that
// contract: a bind failure (a typo'd address, a colliding port from a
// second instance on the same host) surfaces on http.Server's listener
// setup, which happens essentially immediately — nowhere close to this
// bound — so anything that does show up within it is a genuine failure,
// not a slow-starting server.
const metricsBindGrace = 500 * time.Millisecond

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))

	if err := run(logger); err != nil {
		logger.Error("indexer exited", "err", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	dsn, err := requireEnv("DATABASE_URL")
	if err != nil {
		return err
	}
	wsURL, err := requireEnv("BASE_WS_URL")
	if err != nil {
		return err
	}
	httpURL, err := requireEnv("BASE_HTTP_URL")
	if err != nil {
		return err
	}

	pool := os.Getenv("POOL_ADDRESS")
	if pool == "" {
		pool = defaultPool
	}
	lookback, err := envInt("REORG_LOOKBACK", chain.DefaultReorgLookback)
	if err != nil {
		return err
	}
	metricsAddr := os.Getenv("METRICS_ADDR")
	if metricsAddr == "" {
		metricsAddr = defaultMetricsAddr
	}
	promotionInterval, err := envDuration("PROMOTION_INTERVAL", chain.DefaultPromotionInterval)
	if err != nil {
		return err
	}

	// SIGINT/SIGTERM cancel the context, which unwinds the ingestor's head
	// loop cleanly instead of killing it mid-transaction.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	s, err := store.Open(ctx, dsn)
	if err != nil {
		return err
	}
	defer s.Close()

	// Refuse to start against a schema this build will crash on later. A
	// database missing a migration runs perfectly until the first reorg that
	// needs the newer schema, and by then the failure surfaces as a halted
	// pipeline complaining about a reorg it could not persist — which names
	// everything except the migration that was never run.
	if err := store.VerifySchema(ctx, s.DB); err != nil {
		return err
	}

	client, err := chain.New(ctx, wsURL, httpURL)
	if err != nil {
		return err
	}
	defer client.Close()

	// *Client satisfies both RPCClient (following heads) and BlockFetcher
	// (asking for one block by hash during an ancestor walk).
	ix := chain.NewIndexer(s, client, client, pool, lookback, logger)
	ix.SetMetrics(chain.DefaultMetrics)

	// A halt means the index can no longer be proven consistent — a reorg
	// deeper than the lookback window, or a rollback that failed and
	// cannot be replayed. Ingestor.Run returns on it, so this hook is
	// purely for alerting; the exit code is what a supervisor sees.
	ix.Pipeline.OnHalt(func(cause error) {
		logger.Error("PIPELINE HALTED — operator action required", "err", cause)
	})

	// The confidence promoter runs on its own schedule, independent of
	// ingestion — see internal/chain.ConfidencePromoter's doc comment for
	// why (finality moves far slower than heads) and why a failed pass must
	// never be allowed to stop ix.Run below. client satisfies TagFetcher the
	// same way it satisfies RPCClient/BlockFetcher above.
	promoter := chain.NewConfidencePromoter(s, client, logger)
	promoter.SetMetrics(chain.DefaultMetrics)

	// runCtx is derived from ctx, with its own cancel, so the metrics
	// listener and the promoter loop both stop whenever ingestion stops for
	// *any* reason — not only a SIGINT/SIGTERM (which already cancels ctx
	// itself), but also a halted pipeline, which leaves ctx uncancelled
	// while ix.Run returns. Without this they would run on, alone, after
	// the process has nothing left to report or promote.
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	metricsErrCh := make(chan error, 1)
	go func() { metricsErrCh <- metrics.Serve(runCtx, metricsAddr, chain.DefaultMetricsRegistry) }()

	// promoter.Run never returns an error — a failed pass is logged and
	// retried next tick, never fatal to ix.Run below (see its own doc
	// comment). promoterDone exists purely so shutdown can wait for the
	// goroutine to actually exit before this function returns, the same
	// clean-stop contract the metrics listener gets via metricsErrCh.
	promoterDone := make(chan struct{})
	go func() {
		defer close(promoterDone)
		promoter.Run(runCtx, promotionInterval)
	}()

	// Every other startup dependency below this point fails fast:
	// DATABASE_URL, BASE_WS_URL/BASE_HTTP_URL and store.VerifySchema all
	// refuse to start the indexer at all if they're wrong. A colliding or
	// typo'd METRICS_ADDR must not be ingestion-fatal the same way — the
	// whole point of Task 14 is that instrumentation can never gain the
	// power to stop the indexer — but it must not be *silent* either: an
	// indexer that ingests perfectly and was simply never scrapable, with
	// nothing in the logs saying so, can run for the life of the process
	// before anyone notices. See this task's fix report, Finding 2.
	if metricsErr, failed := awaitMetricsBind(metricsErrCh, metricsBindGrace); failed {
		logger.Error("metrics listener failed to start; continuing without it",
			"err", metricsErr, "metrics_addr", metricsAddr)
		// Serve already returned, so metricsErrCh has already delivered its
		// one value and no goroutine is left to send another — draining it
		// again below (after ix.Run returns) would block forever. A closed
		// channel that awaitMetricsBind can recognize is simpler to reason
		// about here than threading an extra bool through to the drain.
		close(metricsErrCh)
	}

	logger.Info("starting indexer", "pool", pool, "reorg_lookback", lookback,
		"metrics_addr", metricsAddr, "promotion_interval", promotionInterval)

	runErr := ix.Run(runCtx)
	// Whichever of these stopped first, stop the others and wait for them —
	// the same bounded-shutdown contract metrics.Serve and ix.Run each
	// already give their own callers individually, just applied to all of
	// them together here. If the metrics listener already failed and its
	// channel was closed above, receiving from it now yields the zero value
	// (nil) instantly instead of blocking — exactly what's wanted, since
	// there is nothing left to wait for. promoter.Run has no error to
	// report, so waiting on promoterDone closing is all shutdown needs from it.
	cancelRun()
	metricsErr := <-metricsErrCh
	<-promoterDone

	if ctx.Err() != nil {
		logger.Info("shutting down")
		return nil
	}
	if runErr != nil {
		return runErr
	}
	return metricsErr
}

// awaitMetricsBind waits up to grace for the metrics listener to report a
// failure on errCh, so a bind failure is visible at startup instead of
// silently sitting in the channel for the life of a healthy process (see
// metricsBindGrace's doc comment). failed is true only if Serve had
// already returned within the window; a timeout with nothing received
// means no news, which for a listener that either binds immediately or
// fails immediately is good news.
func awaitMetricsBind(errCh <-chan error, grace time.Duration) (err error, failed bool) {
	select {
	case err = <-errCh:
		return err, true
	case <-time.After(grace):
		return nil, false
	}
}

func requireEnv(key string) (string, error) {
	v := os.Getenv(key)
	if v == "" {
		return "", fmt.Errorf("%s is required", key)
	}
	return v, nil
}

// envDuration parses key as a time.ParseDuration string (e.g. "30s", "5m"),
// returning def when the variable is unset. A malformed value fails
// startup by name, the same contract envInt already gives REORG_LOOKBACK —
// this project's rule that missing or wrong configuration is loud, not a
// silently ignored default.
func envDuration(key string, def time.Duration) (time.Duration, error) {
	raw := os.Getenv(key)
	if raw == "" {
		return def, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: %q is not a valid duration: %w", key, raw, err)
	}
	return d, nil
}

func envInt(key string, def int) (int, error) {
	raw := os.Getenv(key)
	if raw == "" {
		return def, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: %q is not a number", key, raw)
	}
	return n, nil
}
