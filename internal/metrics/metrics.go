// Package metrics is LedgerLake's Prometheus instrumentation: the
// collector types cmd/indexer and cmd/api build at startup, the machinery
// for constructing them against an isolated registry in tests, and the
// small amount of shared logic (bucketing a reorg's depth, exposing a
// database-derived gauge, running a bare /metrics listener) that both
// binaries need.
//
// # Two processes, two registries -- deliberately, not one shared default
//
// cmd/indexer and cmd/api are separate OS processes with separate memory,
// so nothing here could literally share a registry between them even if it
// tried. The choice that matters is different: this package defines no
// package-level, auto-registering "the" default instance, because a single
// shared default would still be wrong within *one* process. Every plain
// (non-vector) Counter or Gauge a promauto constructor builds is exposed
// the instant it is registered, at its zero value, whether or not the
// process holding it ever calls Inc/Add/Set -- only a *Vec stays invisible
// until WithLabelValues is actually called. So if IndexerMetrics (which
// only cmd/indexer's code ever writes to: reorgs, orphaned rows, ingestion
// lag) and APIMetrics (which only cmd/api's code ever writes to: rollout
// percentage) were fields on one struct built by one constructor, then
// whichever binary called that constructor for its own purposes would also
// register the *other* binary's fields -- and cmd/api's /metrics would
// report ledgerlake_rows_orphaned_total pinned at zero forever, the exact
// "worse than missing" failure mode this task's brief calls out for
// metrics with no writer at all, just inflicted by architecture instead of
// by omission.
//
// The fix is the two structs below, each built by its own constructor
// against a *prometheus.Registry the caller supplies, plus a
// production-use default *per struct*, not one shared default. Those
// per-struct defaults live in internal/chain and internal/api respectively
// -- not in this package -- specifically so that constructing one can never
// happen as a side effect of importing this package from the other
// binary's dependency graph. See internal/chain's and internal/api's own
// metrics.go for that wiring and the fuller reasoning.
//
// # promauto.With(reg), not promauto.New*
//
// Every collector below is built through a constructor that takes a
// prometheus.Registerer, using promauto.With(reg) rather than the
// package-level promauto.New* helpers (which register into
// prometheus.DefaultRegisterer implicitly). That is what makes
// metrics_test.go possible at all: a test builds its own
// prometheus.NewRegistry(), gets back a struct wired to nothing else, and
// can assert against it with prometheus/client_golang/prometheus/testutil
// without a second test in the same package ever panicking on a duplicate
// registration or seeing state an earlier test left behind.
//
// # Only what has a writer
//
// A brief for this task also named ledgerlake_view_compute_lag_seconds and
// a package-level ledgerlake_commit_log_size gauge. commit_log_size is kept
// here, as RegisterCommitLogSize -- commit_log is written by every
// production commit path in internal/store, so a scrape-time COUNT(*)
// against it is a real, meaningful number. view_compute_lag_seconds is not
// kept: it would measure staleness against the last time a view's output
// was recomputed, and nothing in this codebase recomputes view_output on a
// schedule -- Task 11's own report already records that invalidation is
// wired in and a refresh job is not (see internal/views/recompute.go's
// InvalidateAllOverlapping). grep for "INSERT INTO view_output" turns up
// only test fixtures. A gauge over a column nothing production ever writes
// would read exactly the "always absent" failure this package's doc
// comment above already commits to not shipping, so it was removed rather
// than kept because a brief once listed it.
package metrics

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// NewRegistry builds the kind of Prometheus registry either binary should
// serve: an isolated one (never prometheus.DefaultRegisterer, for the
// reasons this package's doc comment gives at length) that already carries
// the standard Go runtime and process collectors.
//
// Those two collectors are why this function exists rather than each
// binary calling prometheus.NewRegistry() itself, which is what both did
// before. A bare registry exposes only what this project explicitly
// registers against it, so /metrics answered with ledgerlake_* series and
// nothing else — no go_goroutines, no go_memstats_*, no
// process_resident_memory_bytes, no process_cpu_seconds_total. Those are
// the first series anyone who has operated a Go service looks for, and
// they are what answers questions this project's own metrics cannot: a
// goroutine count climbing without bound is a leak, and neither
// ledgerlake_ingestion_lag_blocks nor ledgerlake_ingestor_consecutive_failures
// would move while it happened. A scrape that is missing them is not
// distinguishable, from the outside, from an exporter that is broken.
//
// MustRegister is safe here: the registry is created two lines above and
// nothing else can have registered into it, so the only failure mode
// (duplicate registration) cannot occur. A panic would mean this function
// itself is wrong, which is a programming error rather than a runtime
// condition to handle.
func NewRegistry() *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return reg
}

// IndexerMetrics holds every collector cmd/indexer's own process produces:
// what it observed while following the chain and writing to Postgres. It
// says nothing about view rollout state -- that is cmd/api's story to
// tell, via APIMetrics -- because cmd/indexer's code never touches
// materialized_views.
type IndexerMetrics struct {
	// ReorgsDetected counts every chain reorganization this indexer has
	// resolved, labelled by a bounded depth_bucket (see DepthBucket) rather
	// than the raw depth: reorg depth is effectively attacker/chain
	// influenced (a deep, unusual fork produces an arbitrary integer), and
	// a label with unbounded cardinality is the standard way to make a
	// Prometheus deployment fall over as a time series database.
	//
	// This is incremented from chain.Pipeline.OnBlock's own reorg
	// notification, which only fires once a reorg's rollback has committed
	// -- see that method's doc comment on why a ReorgEvent is a once-only
	// signal. It is deliberately not derived from counting commit_log rows
	// with operation='rollback': this project's own ruling (recorded in the
	// task plan) is that a crash-recovery discard also writes a 'rollback'
	// row, so that count answers "how many times was something rolled
	// back", not "how many reorgs happened" -- two different questions a
	// dashboard reader would otherwise conflate. A bad value here (a rate
	// that suddenly climbs) means Base is reorganizing more often or more
	// deeply than this deployment's lookback window expects, which is
	// exactly the condition ErrNoCommonAncestor halts the pipeline for.
	ReorgsDetected *prometheus.CounterVec

	// RowsOrphaned counts swap_events rows a reorg has relabelled
	// 'orphaned', across every reorg this process has resolved. It moves in
	// lockstep with ReorgsDetected's Inc() (both are written from the same
	// call site, after the same commit) but answers a different question:
	// not "how often" but "how much data did each reorg actually touch". A
	// value that grows much faster than ReorgsDetected means individual
	// reorgs are orphaning unusually large ranges -- worth knowing even
	// when the reorg *count* looks unremarkable.
	RowsOrphaned prometheus.Counter

	// IngestionLag reports, as of the most recently received chain head,
	// how many blocks are still pending *before* that head -- that is,
	// blocks strictly between the ingestor's cursor and the arriving head,
	// not counting the head itself (see chain.ingestionLag). Zero is the
	// ordinary, healthy reading: on Base's normal single-block cadence a
	// new head arrives exactly one block past the cursor, which has no
	// blocks strictly between them, so a caught-up ingestor reads 0 on
	// essentially every head, not merely "sometimes, between gaps". A
	// non-zero value means at least one full block sits between what was
	// already processed and what just arrived -- the gap a dropped
	// WebSocket subscription, or a node coalescing several new heads into
	// one notification, leaves behind, which the ingestor's own backfill
	// loop is about to close before finishing this head. A single elevated
	// reading is therefore expected and self-resolving, not an alert
	// condition by itself; a value that stays elevated *across several
	// consecutive heads* is the real signal, since that only happens when
	// backfill itself cannot keep pace -- a slow RPC endpoint, an
	// overloaded database, or a pipeline halt silently leaving the cursor
	// stalled while new heads keep arriving on the subscription.
	IngestionLag prometheus.Gauge

	// ConfidenceSafeHeight is the highest block height the connected node
	// reported as its "safe" tag as of the most recent confidence-tier
	// promotion pass (internal/chain's ConfidencePromoter). It answers "how
	// far has the safe watermark advanced" -- not "how many rows are
	// safe", which is a question about the promotion the node's own
	// consensus is willing to make, independent of whether this indexer
	// has caught up on ingesting that far. A value that stops advancing
	// while IngestionLag stays healthy means the connected node itself has
	// stopped moving its safe tag, not that this process has a problem.
	ConfidenceSafeHeight prometheus.Gauge

	// ConfidenceFinalizedHeight is the same reading for the node's
	// "finalized" tag. This is the number that makes the Bronze/Silver/Gold
	// tier model observable on a dashboard: everything at or below it is
	// immutable (see migrations/002_confidence_tier.up.sql's CHECK and
	// MarkOrphaned's finalized guard), and on Base it should trail
	// ConfidenceSafeHeight by minutes, following L1 finality. A value of 0
	// after the promoter has run at least once means the node has never
	// reported a finalized block -- worth an alert on any chain that has
	// been live a while.
	ConfidenceFinalizedHeight prometheus.Gauge

	// ConsecutiveFailures reports how many chain heads in a row the
	// ingestor has failed to fully process, as of the most recently
	// received head -- reset to zero the instant one succeeds.
	//
	// This is a different question from IngestionLag, and answering it was
	// the missing signal in the 2026-08-12 production incident: a 429 from
	// the RPC provider was retried on every new head, roughly every two
	// seconds, for four days, and every one of those four days looked
	// identical to a healthy node slowly draining a large, ordinary
	// backlog -- IngestionLag was elevated and climbing, exactly what a
	// real backfill produces while it works. Nothing distinguished "behind
	// but making progress" from "behind and has not completed a single
	// head in four days", because nothing counted attempts that failed
	// outright. This does: it moves only when processBlock itself keeps
	// returning an error, independent of how wide the gap is. A value that
	// climbs instead of resetting to zero means the indexer has not landed
	// a single head in that many tries -- an alert on "> 0 for 5 minutes"
	// (any nonzero duration, since the healthy steady-state value is always
	// exactly 0) is the check that would have caught this incident on day
	// one instead of day four.
	ConsecutiveFailures prometheus.Gauge
}

// NewIndexerMetrics builds an IndexerMetrics whose collectors are
// registered against reg. Passing a fresh prometheus.NewRegistry() is what
// gives a test an instance nothing else can write into; production code
// uses the per-process default in internal/chain (chain.DefaultMetrics),
// wired to internal/chain.DefaultMetricsRegistry.
func NewIndexerMetrics(reg prometheus.Registerer) *IndexerMetrics {
	f := promauto.With(reg)
	return &IndexerMetrics{
		ReorgsDetected: f.NewCounterVec(prometheus.CounterOpts{
			Name: "ledgerlake_reorgs_detected_total",
			Help: "Total number of chain reorganizations this indexer has detected and resolved, by depth_bucket.",
		}, []string{"depth_bucket"}),
		RowsOrphaned: f.NewCounter(prometheus.CounterOpts{
			Name: "ledgerlake_rows_orphaned_total",
			Help: "Total number of swap_events rows marked orphaned by a resolved chain reorganization.",
		}),
		IngestionLag: f.NewGauge(prometheus.GaugeOpts{
			Name: "ledgerlake_ingestion_lag_blocks",
			Help: "Blocks between the chain tip most recently observed and the ingestor's own cursor.",
		}),
		ConfidenceSafeHeight: f.NewGauge(prometheus.GaugeOpts{
			Name: "ledgerlake_confidence_safe_height",
			Help: "Highest block height named by the connected node's own \"safe\" tag as of the last confidence promotion pass.",
		}),
		ConfidenceFinalizedHeight: f.NewGauge(prometheus.GaugeOpts{
			Name: "ledgerlake_confidence_finalized_height",
			Help: "Highest block height named by the connected node's own \"finalized\" tag as of the last confidence promotion pass. Rows at or below this height are immutable.",
		}),
		ConsecutiveFailures: f.NewGauge(prometheus.GaugeOpts{
			Name: "ledgerlake_ingestor_consecutive_failures",
			Help: "Chain heads in a row the ingestor has failed to fully process, as of the most recently received head. 0 means the most recent head succeeded; a value that keeps climbing rather than resetting means the indexer is stalled, not merely behind.",
		}),
	}
}

// APIMetrics holds the collector cmd/api's own process produces directly:
// the rollout percentage of a materialized view version, moved only by an
// operator calling POST /views/{name}/promote or /rollback. The
// commit_log_size gauge is deliberately not a field here -- see
// RegisterCommitLogSize's doc comment for why a *sql.DB-backed collector
// cannot be part of a struct this package's production default constructs
// before a database connection exists.
type APIMetrics struct {
	// ViewRolloutPct is the current rollout percentage of one
	// (view_name, version), set when a promote lands and removed --not
	// zeroed, removed -- the moment that version reaches 'rolled_back'.
	// Removing rather than zeroing is what keeps the series count bounded:
	// versions accumulate in materialized_views forever (it is this
	// project's audit trail), but 'rolled_back' is a terminal state in
	// this project's rollout state machine (internal/control's doc
	// comment) -- a retired version never comes back, so there is never a
	// reason to report a percentage for it again. A value of 0 here would
	// be indistinguishable from "just registered, not yet promoted";
	// absence is the only representation that does not lie about a version
	// that was pulled.
	ViewRolloutPct *prometheus.GaugeVec
}

// NewAPIMetrics builds an APIMetrics whose collectors are registered
// against reg. See NewIndexerMetrics's doc comment -- the same reasoning
// applies here, mirrored for cmd/api's own default in internal/api.
func NewAPIMetrics(reg prometheus.Registerer) *APIMetrics {
	f := promauto.With(reg)
	return &APIMetrics{
		ViewRolloutPct: f.NewGaugeVec(prometheus.GaugeOpts{
			Name: "ledgerlake_view_rollout_pct",
			Help: "Current rollout percentage of one materialized view version. Absent once the version is rolled_back.",
		}, []string{"view_name", "version"}),
	}
}

// depthBucketBounds are the upper edges of every depth_bucket other than
// the last, in ascending order, paired with the label DepthBucket returns
// for a depth at or below that edge. The buckets are small and fixed by
// design (six labels total, for the lifetime of this deployment) rather
// than one label per observed depth: reorg depth is a value this project
// does not control (it is a fact about how far Base itself forked), and an
// unbounded label is the textbook way a Prometheus series count grows
// without limit.
//
// The bucket edges themselves track this project's own reorg-handling
// constants: 1 is the overwhelmingly common case (a one-block tip
// replacement); 5 and 20 split the remaining "normal" range roughly by
// order of magnitude; 64 is chain.NewReorgDetector's own default
// maxLookback, so "21-64" is every reorg this indexer can still resolve
// without operator intervention and "65+" is every reorg that would in
// fact halt the pipeline (ErrNoCommonAncestor) -- seeing any count at all
// in that last bucket is itself the alert.
var depthBucketBounds = []struct {
	upTo  int
	label string
}{
	{0, "0"},
	{1, "1"},
	{5, "2-5"},
	{20, "6-20"},
	{64, "21-64"},
}

// DepthBucket maps a reorg's depth to one of a small, fixed set of label
// values for ReorgsDetected's depth_bucket label. depth <= 0 is not
// expected from a genuine reorg (chain.ReorgEvent.Depth is always the
// positive distance a real fork walk measured) but is bucketed rather than
// mishandled, so a defensive caller never has to special-case it.
func DepthBucket(depth int) string {
	for _, b := range depthBucketBounds {
		if depth <= b.upTo {
			return b.label
		}
	}
	return "65+"
}

// commitLogSizeDesc describes the commit_log_size gauge RegisterCommitLogSize
// builds -- shared by the collector's Describe and Collect so the two can
// never drift apart.
var commitLogSizeDesc = prometheus.NewDesc(
	"ledgerlake_commit_log_size",
	"Total number of rows in commit_log, this project's append-only version history for swap_events.",
	nil, nil,
)

// commitLogQueryTimeout bounds how long a single /metrics scrape may spend
// waiting on the COUNT(*) query below. A scrape that hangs on a slow
// database should time out and report the scrape as failed, not block
// Prometheus's whole scrape of this process indefinitely.
const commitLogQueryTimeout = 3 * time.Second

// commitLogSizeCollector is a prometheus.Collector that queries commit_log
// at scrape time rather than being kept current by a background poller.
//
// # Why a scrape-time query, not a poller
//
// commit_log has no schedule of its own that a poller would be
// synchronized to -- rows land whenever a swap append, a reorg rollback or
// a restore commits, which is exactly whenever the ingestor happens to be
// running, not on a timer. A poller would either run on some arbitrary
// interval (adding staleness and a goroutine that has to be started,
// stopped and reasoned about independently of the request that actually
// wants the number) or would have to be triggered by the same writes this
// collector can just read directly. Querying on Collect keeps this
// stateless: every scrape gets the true row count as of that moment, and
// there is no lifecycle to manage beyond registering the collector once.
type commitLogSizeCollector struct {
	db      *sql.DB
	timeout time.Duration
}

// RegisterCommitLogSize registers a commit_log_size collector against reg.
//
// This is not a field on APIMetrics because it needs a *sql.DB, which does
// not exist yet at the point production wiring builds the per-process
// default (internal/api's package-level var runs at package init, before
// main() has opened a database connection) -- so it is registered
// explicitly, once, from cmd/api's own main() after the DB handle is
// known. See that file for the call site.
func RegisterCommitLogSize(reg prometheus.Registerer, db *sql.DB) error {
	return reg.Register(&commitLogSizeCollector{db: db, timeout: commitLogQueryTimeout})
}

func (c *commitLogSizeCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- commitLogSizeDesc
}

// Collect runs the scrape-time query described in commitLogSizeCollector's
// doc comment. An empty table is not an error -- COUNT(*) on zero rows is
// zero, a perfectly sane answer for a freshly migrated database that
// hasn't ingested anything yet. A query failure (a timeout, a connection
// the pool couldn't hand out) is reported to Prometheus as an invalid
// metric rather than silently omitted, so a scrape that could not reach
// the database is visible as a scrape error instead of looking identical
// to "the table happens to be empty".
func (c *commitLogSizeCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()

	var n float64
	if err := c.db.QueryRowContext(ctx, `SELECT count(*) FROM commit_log`).Scan(&n); err != nil {
		ch <- prometheus.NewInvalidMetric(commitLogSizeDesc, fmt.Errorf("metrics: commit_log_size: %w", err))
		return
	}
	ch <- prometheus.MustNewConstMetric(commitLogSizeDesc, prometheus.GaugeValue, n)
}

// viewRolloutPctDesc describes the view_rollout_pct gauge.
var viewRolloutPctDesc = prometheus.NewDesc(
	"ledgerlake_view_rollout_pct",
	"Current rollout percentage of one materialized view version. Absent once the version is rolled_back.",
	[]string{"view_name", "version"}, nil,
)

// viewRolloutPctCollector reads materialized_views at scrape time, so the
// series survive a restart and cannot drift from the table.
type viewRolloutPctCollector struct {
	db      *sql.DB
	timeout time.Duration
}

// RegisterViewRolloutPct registers a view_rollout_pct collector against reg:
// one series per (view_name, version) that is not rolled_back. 'rolled_back'
// is terminal and reported by absence, not 0 -- 0 would be a rollout
// percentage, not "pulled".
func RegisterViewRolloutPct(reg prometheus.Registerer, db *sql.DB) error {
	return reg.Register(&viewRolloutPctCollector{db: db, timeout: commitLogQueryTimeout})
}

func (c *viewRolloutPctCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- viewRolloutPctDesc
}

// Collect reports a query failure as an invalid metric, for the same reason
// commitLogSizeCollector does.
func (c *viewRolloutPctCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()

	fail := func(err error) {
		ch <- prometheus.NewInvalidMetric(viewRolloutPctDesc, fmt.Errorf("metrics: view_rollout_pct: %w", err))
	}
	rows, err := c.db.QueryContext(ctx,
		`SELECT view_name, version, rollout_pct FROM materialized_views WHERE status <> 'rolled_back'`)
	if err != nil {
		fail(err)
		return
	}
	defer rows.Close()
	for rows.Next() {
		var name, version string
		var pct float64
		if err := rows.Scan(&name, &version, &pct); err != nil {
			fail(err)
			return
		}
		ch <- prometheus.MustNewConstMetric(viewRolloutPctDesc, prometheus.GaugeValue, pct, name, version)
	}
	if err := rows.Err(); err != nil {
		fail(err)
	}
}

// shutdownTimeout bounds how long Serve waits for its listener to close
// once its context is cancelled, matching internal/api/server.go's Serve
// -- see that method's doc comment for why the bound exists and why it is
// applied via a background context rather than the (already-cancelled) ctx
// Serve was called with.
const shutdownTimeout = 10 * time.Second

// Serve runs a bare HTTP server exposing only /metrics, gathered from
// gatherer, until ctx is cancelled -- then shuts it down gracefully and
// returns nil, the same clean-stop contract internal/api/server.go's Serve
// established (a cancelled context is not a failure, and a caller must not
// log.Fatal on it).
//
// This exists because cmd/indexer has nowhere else to serve /metrics from:
// unlike cmd/api, it runs no HTTP server of its own (its job is to follow
// a WebSocket subscription and write to Postgres), so the metrics this
// process produces -- reorgs, orphaned rows, ingestion lag -- would never
// be scrapable without a listener of their own. Deliberately minimal: one
// route, no middleware, no auth, matching this project's stated scope for
// this task (instrumentation only).
func Serve(ctx context.Context, addr string, gatherer prometheus.Gatherer) error {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(gatherer, promhttp.HandlerOpts{}))
	srv := &http.Server{Addr: addr, Handler: mux}

	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()

	select {
	case err := <-errCh:
		// srv exited on its own before anything asked it to -- almost
		// always a bind failure (the port is taken, or addr is invalid).
		// That is a genuine error, not a clean stop, and must be reported
		// as one.
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("metrics: graceful shutdown: %w", err)
		}
		// Drain the ListenAndServe goroutine so it cannot leak. On a clean
		// Shutdown this is always http.ErrServerClosed, which is success
		// from this function's point of view, not a fatal error.
		if err := <-errCh; err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}
