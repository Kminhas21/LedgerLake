package chain

import (
	"miniedge/blockchain/internal/metrics"
)

// DefaultMetricsRegistry is cmd/indexer's production Prometheus registry.
// It exists as its own package-level var -- not prometheus.DefaultRegisterer
// -- so cmd/indexer's main() has something concrete to hand to
// metrics.Serve, and so a test that wants an isolated registry (see
// internal/metrics' own doc comment on why prometheus.DefaultRegisterer is
// never the right choice for a test) never has to touch this one at all: it
// builds its own with prometheus.NewRegistry() and metrics.NewIndexerMetrics,
// and calls Pipeline.SetMetrics / Ingestor.SetMetrics directly instead of
// going through DefaultMetrics below.
//
// metrics.NewRegistry() rather than a bare prometheus.NewRegistry(): it
// arrives with the standard Go runtime and process collectors already
// registered, so cmd/indexer's :9100 exposition carries go_goroutines and
// process_resident_memory_bytes alongside the ledgerlake_* series. See that
// function's doc comment for why a scrape missing them is worse than it
// looks. A test builds a bare registry instead, since it is asserting on
// this project's own collectors and has no use for the runtime's.
var DefaultMetricsRegistry = metrics.NewRegistry()

// DefaultMetrics is cmd/indexer's production IndexerMetrics instance,
// registered against DefaultMetricsRegistry above.
//
// This lives here -- in internal/chain, not in internal/metrics itself --
// for the reason internal/metrics' own package doc comment gives at length:
// a package-level, auto-registering default sitting in internal/metrics
// would register the moment anything imports that package, and cmd/api
// imports internal/metrics too (for RegisterCommitLogSize), which would
// otherwise register IndexerMetrics -- collectors cmd/api's process never
// writes to -- into a registry cmd/api never serves. Keeping the default
// here means only cmd/indexer's own dependency graph ever constructs it.
var DefaultMetrics = metrics.NewIndexerMetrics(DefaultMetricsRegistry)
