// Command api serves LedgerLake's HTTP surface — the events feed, time
// travel, the ad-hoc SQL query layer, table and reorg metadata, and the
// materialized-view rollout control plane (promote/rollback) — reading
// from the same Postgres database cmd/indexer writes to. See
// internal/api's package doc comment for the full route list and this
// project's error-handling and scope decisions.
//
// All configuration comes from environment variables, matching
// cmd/indexer's own convention:
//
//	DATABASE_URL   Postgres DSN (required)
//	HTTP_ADDR      address to listen on (default ":8080")
//
// GET /metrics is served on that same address and port — this binary has
// no separate metrics listener the way cmd/indexer does, because it
// already runs an HTTP server with a router metrics can be one more route
// on.
//
// This binary depends on migration 004 (materialized_views, view_output)
// in addition to everything cmd/indexer needs, because /views and its
// promote/rollback endpoints read and write those tables. store.VerifySchema
// checks for 004 the same way it has always checked for 001-003, so a
// database migrated only through 003 is refused here at startup with the
// migration named, rather than failing confusingly on the first /views
// request against a table that does not exist.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"miniedge/blockchain/internal/api"
	"miniedge/blockchain/internal/metrics"
	"miniedge/blockchain/internal/store"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))

	if err := run(logger); err != nil {
		logger.Error("api exited", "err", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	dsn, err := requireEnv("DATABASE_URL")
	if err != nil {
		return err
	}
	addr := os.Getenv("HTTP_ADDR")
	if addr == "" {
		addr = ":8080"
	}

	// SIGINT/SIGTERM cancel the context, which api.Server.Serve turns into
	// a bounded graceful shutdown rather than the process being killed
	// mid-request. Mirrors cmd/indexer's own shutdown handling.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	s, err := store.Open(ctx, dsn)
	if err != nil {
		return err
	}
	defer s.Close()

	// See this file's package doc comment: this is the same startup-time
	// refusal cmd/indexer has always had for 001-003, extended to cover
	// 004 now that this binary depends on it too.
	if err := store.VerifySchema(ctx, s.DB); err != nil {
		return err
	}

	// Registered here, not at package init: commit_log_size needs a live
	// *sql.DB to query, which does not exist until store.Open above has
	// returned — see metrics.RegisterCommitLogSize's own doc comment.
	if err := metrics.RegisterCommitLogSize(api.DefaultMetricsRegistry, s.DB); err != nil {
		return err
	}

	if err := metrics.RegisterViewRolloutPct(api.DefaultMetricsRegistry, s.DB); err != nil {
		return err
	}

	srv := api.NewServer(s.DB, logger)
	logger.Info("api listening", "addr", addr)

	// Serve returns nil on a clean shutdown (ctx cancelled) and a real
	// error otherwise — see api.Server.Serve's doc comment for why that
	// distinction matters and what the brief this replaces got wrong
	// (log.Fatal(srv.Serve(...)), which turned every SIGTERM into a
	// logged fatal error and a non-zero exit).
	return srv.Serve(ctx, addr)
}

func requireEnv(key string) (string, error) {
	v := os.Getenv(key)
	if v == "" {
		return "", fmt.Errorf("%s is required", key)
	}
	return v, nil
}
