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
	"miniedge/blockchain/internal/store"
)

// defaultPool is the Base mainnet WETH/USDC 0.05% Uniswap V3 pool.
const defaultPool = "0xd0b53d9277642d899df5c87a3966a349a798f224"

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

	// A halt means the index can no longer be proven consistent — a reorg
	// deeper than the lookback window, or a rollback that failed and
	// cannot be replayed. Ingestor.Run returns on it, so this hook is
	// purely for alerting; the exit code is what a supervisor sees.
	ix.Pipeline.OnHalt(func(cause error) {
		logger.Error("PIPELINE HALTED — operator action required", "err", cause)
	})

	logger.Info("starting indexer", "pool", pool, "reorg_lookback", lookback)

	err = ix.Run(ctx)
	if ctx.Err() != nil {
		logger.Info("shutting down")
		return nil
	}
	return err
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
