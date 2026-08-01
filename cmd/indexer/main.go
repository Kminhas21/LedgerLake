// Command indexer follows Base mainnet and indexes one Uniswap V3 pool's
// Swap events into Postgres with Delta-Lake-style versioning.
//
// All configuration comes from environment variables — there is no config
// file — so the same binary runs unchanged in every environment:
//
// The database must have every migration in migrations/ applied before the
// indexer will start; see the README. It checks at startup rather than
// discovering it mid-reorg.
//
//	DATABASE_URL   Postgres DSN (required)
//	BASE_WS_URL    Base mainnet WebSocket RPC endpoint (required)
//	BASE_HTTP_URL  Base mainnet HTTP RPC endpoint (required)
//	POOL_ADDRESS   pool to index (default: the WETH/USDC 0.05% pool)
//	REORG_LOOKBACK how many blocks of history to keep for reorg
//	               resolution (default 64)
//	METRICS_ADDR   address the Prometheus /metrics listener binds to
//	               (default :9100). This binary runs no other HTTP server,
//	               so without this listener its own metrics — reorgs
//	               detected, rows orphaned, ingestion lag — are produced
//	               but never scrapable.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"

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
	lookback, err := envInt("REORG_LOOKBACK", 64)
	if err != nil {
		return err
	}
	metricsAddr := os.Getenv("METRICS_ADDR")
	if metricsAddr == "" {
		metricsAddr = defaultMetricsAddr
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

	// runCtx is derived from ctx, with its own cancel, so the metrics
	// listener stops whenever ingestion stops for *any* reason — not only a
	// SIGINT/SIGTERM (which already cancels ctx itself), but also a halted
	// pipeline, which leaves ctx uncancelled while ix.Run returns. Without
	// this the metrics listener would run on, alone, after the process has
	// nothing left to report.
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	metricsErrCh := make(chan error, 1)
	go func() { metricsErrCh <- metrics.Serve(runCtx, metricsAddr, chain.DefaultMetricsRegistry) }()

	logger.Info("starting indexer", "pool", pool, "reorg_lookback", lookback, "metrics_addr", metricsAddr)

	runErr := ix.Run(runCtx)
	// Whichever of the two stopped first, stop the other and wait for it —
	// the same bounded-shutdown contract metrics.Serve and ix.Run each
	// already give their own callers individually, just applied to both of
	// them together here.
	cancelRun()
	metricsErr := <-metricsErrCh

	if ctx.Err() != nil {
		logger.Info("shutting down")
		return nil
	}
	if runErr != nil {
		return runErr
	}
	return metricsErr
}

func requireEnv(key string) (string, error) {
	v := os.Getenv(key)
	if v == "" {
		return "", fmt.Errorf("%s is required", key)
	}
	return v, nil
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
