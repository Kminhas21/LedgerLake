package api

import (
	"miniedge/blockchain/internal/metrics"
)

// DefaultMetricsRegistry is cmd/api's production Prometheus registry.
// NewServer's /metrics route is served from it, and cmd/api's main()
// registers the commit_log_size collector against it once the database
// handle exists (metrics.RegisterCommitLogSize) -- see that function's own
// doc comment for why that registration cannot happen here, at package init
// time, before any *sql.DB exists.
//
// A test that wants an isolated registry (see internal/metrics' own doc
// comment on why prometheus.DefaultRegisterer, and by extension this
// package-level var, is never the right choice for a test asserting on
// specific values) builds its own with prometheus.NewRegistry() and
// metrics.NewAPIMetrics, and calls Server.SetMetrics rather than reading or
// writing DefaultMetricsRegistry.
//
// metrics.NewRegistry() rather than a bare prometheus.NewRegistry(): it
// arrives with the standard Go runtime and process collectors already
// registered, so cmd/api's /metrics carries go_goroutines and
// process_resident_memory_bytes alongside the ledgerlake_* series. See that
// function's doc comment for why a scrape missing them is worse than it
// looks. A test builds a bare registry instead, since it is asserting on
// this project's own collectors and has no use for the runtime's.
var DefaultMetricsRegistry = metrics.NewRegistry()

// DefaultMetrics is cmd/api's production APIMetrics instance, registered
// against DefaultMetricsRegistry above and wired into every *Server
// NewServer builds unless a caller overrides it with SetMetrics.
//
// This lives here -- in internal/api, not in internal/metrics itself -- for
// the reason internal/metrics' own package doc comment gives at length: a
// package-level, auto-registering default sitting in internal/metrics would
// register the moment anything imports that package, and cmd/indexer
// imports internal/metrics too, which would otherwise register APIMetrics
// -- collectors cmd/indexer's process never writes to -- into a registry
// cmd/indexer never serves. Keeping the default here means only cmd/api's
// own dependency graph ever constructs it.
var DefaultMetrics = metrics.NewAPIMetrics(DefaultMetricsRegistry)
