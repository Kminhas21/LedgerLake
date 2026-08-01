package chain

import (
	"github.com/prometheus/client_golang/prometheus"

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
var DefaultMetricsRegistry = prometheus.NewRegistry()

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
