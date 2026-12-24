package api

import (
	"miniedge/blockchain/internal/metrics"
)

// DefaultMetricsRegistry is cmd/api's production Prometheus registry.
// NewServer's /metrics route is served from it, and cmd/api's main()
// registers the database-backed collectors against it once the handle
// exists (metrics.RegisterCommitLogSize, metrics.RegisterViewRolloutPct),
// which cannot happen here, at package init time, before any *sql.DB exists.
//
// metrics.NewRegistry() rather than a bare prometheus.NewRegistry(): it
// arrives with the standard Go runtime and process collectors already
// registered, so cmd/api's /metrics carries go_goroutines and
// process_resident_memory_bytes alongside the ledgerlake_* series. See that
// function's doc comment for why a scrape missing them is worse than it
// looks.
var DefaultMetricsRegistry = metrics.NewRegistry()
