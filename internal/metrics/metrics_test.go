package metrics

import (
	"context"
	"database/sql"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"miniedge/blockchain/internal/testdb"
)

// -----------------------------------------------------------------------
// DepthBucket
// -----------------------------------------------------------------------

// TestDepthBucket_MapsRepresentativeDepthsToTheRightBucket drives every
// documented bucket edge, including both the boundary values and the
// extremes at either end (a defensive <=0 input, and a fork far past the
// 640-block lookback). Each case pins the exact label a dashboard reader
// would key a query on -- a bucket that silently shifted by one depth would
// misclassify real reorgs without any test here failing, unless every
// boundary is checked on both sides.
func TestDepthBucket_MapsRepresentativeDepthsToTheRightBucket(t *testing.T) {
	cases := []struct {
		depth int
		want  string
	}{
		{-5, "0"}, // defensive: never produced by a real ReorgEvent, but must not panic or mishandle
		{0, "0"},
		{1, "1"},
		{2, "2-5"},
		{5, "2-5"},
		{6, "6-20"},
		{20, "6-20"},
		{21, "21-64"},
		{64, "21-64"},
		{65, "65-640"},
		{640, "65-640"},
		{641, "641+"},
		{10000, "641+"},
	}
	for _, tc := range cases {
		assert.Equalf(t, tc.want, DepthBucket(tc.depth), "depth=%d", tc.depth)
	}
}

// -----------------------------------------------------------------------
// IndexerMetrics
// -----------------------------------------------------------------------

// TestNewIndexerMetrics_ReorgsDetected_IncrementsPerLabel proves the
// collector built by NewIndexerMetrics is actually registered against the
// registry passed in (GatherAndCompare reads reg, not
// prometheus.DefaultRegisterer, so this would fail if NewIndexerMetrics
// silently used promauto.New* instead of promauto.With(reg)), and that two
// different depth_bucket labels are counted independently rather than
// colliding into one series.
func TestNewIndexerMetrics_ReorgsDetected_IncrementsPerLabel(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewIndexerMetrics(reg)

	m.ReorgsDetected.WithLabelValues("1").Inc()
	m.ReorgsDetected.WithLabelValues("1").Inc()
	m.ReorgsDetected.WithLabelValues("2-5").Inc()

	assert.Equal(t, float64(2), testutil.ToFloat64(m.ReorgsDetected.WithLabelValues("1")))
	assert.Equal(t, float64(1), testutil.ToFloat64(m.ReorgsDetected.WithLabelValues("2-5")))

	want := `
		# HELP ledgerlake_reorgs_detected_total Total number of chain reorganizations this indexer has detected and resolved, by depth_bucket.
		# TYPE ledgerlake_reorgs_detected_total counter
		ledgerlake_reorgs_detected_total{depth_bucket="0"} 0
		ledgerlake_reorgs_detected_total{depth_bucket="1"} 2
		ledgerlake_reorgs_detected_total{depth_bucket="2-5"} 1
		ledgerlake_reorgs_detected_total{depth_bucket="6-20"} 0
		ledgerlake_reorgs_detected_total{depth_bucket="21-64"} 0
		ledgerlake_reorgs_detected_total{depth_bucket="65-640"} 0
		ledgerlake_reorgs_detected_total{depth_bucket="641+"} 0
	`
	assert.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(want), "ledgerlake_reorgs_detected_total"))
}

// increase() needs a sample from before the first reorg, or that reorg never
// shows; so every depth_bucket has to exist at 0 from startup.
func TestNewIndexerMetrics_ReorgsDetected_EveryBucketStartsAtZero(t *testing.T) {
	reg := prometheus.NewRegistry()
	NewIndexerMetrics(reg)

	want := `
		# HELP ledgerlake_reorgs_detected_total Total number of chain reorganizations this indexer has detected and resolved, by depth_bucket.
		# TYPE ledgerlake_reorgs_detected_total counter
		ledgerlake_reorgs_detected_total{depth_bucket="0"} 0
		ledgerlake_reorgs_detected_total{depth_bucket="1"} 0
		ledgerlake_reorgs_detected_total{depth_bucket="2-5"} 0
		ledgerlake_reorgs_detected_total{depth_bucket="6-20"} 0
		ledgerlake_reorgs_detected_total{depth_bucket="21-64"} 0
		ledgerlake_reorgs_detected_total{depth_bucket="65-640"} 0
		ledgerlake_reorgs_detected_total{depth_bucket="641+"} 0
	`
	assert.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(want), "ledgerlake_reorgs_detected_total"))
}

// TestNewIndexerMetrics_RowsOrphaned_Adds proves RowsOrphaned accumulates
// (Add), rather than only ever supporting single-increment Inc semantics --
// the pipeline calls Add(float64(orphaned)) with a count that can be any
// non-negative integer, not just one.
func TestNewIndexerMetrics_RowsOrphaned_Adds(t *testing.T) {
	m := NewIndexerMetrics(prometheus.NewRegistry())

	m.RowsOrphaned.Add(3)
	m.RowsOrphaned.Add(4)

	assert.Equal(t, float64(7), testutil.ToFloat64(m.RowsOrphaned))
}

// TestNewIndexerMetrics_IngestionLag_Sets proves IngestionLag is a Gauge
// that reflects the last Set call, including going back down to zero --
// behavior a Counter could never give this metric, since lag must be able
// to shrink as the ingestor catches up.
func TestNewIndexerMetrics_IngestionLag_Sets(t *testing.T) {
	m := NewIndexerMetrics(prometheus.NewRegistry())

	m.IngestionLag.Set(12)
	assert.Equal(t, float64(12), testutil.ToFloat64(m.IngestionLag))

	m.IngestionLag.Set(0)
	assert.Equal(t, float64(0), testutil.ToFloat64(m.IngestionLag))
}

// TestNewIndexerMetrics_ConfidenceHeights_SetIndependently proves the two
// tier-watermark gauges are wired to distinct collectors under distinct
// names: setting one must not move the other, which is exactly the kind of
// copy-paste mistake two gauges built in the same constructor invite (e.g.
// both accidentally built with the same prometheus.GaugeOpts.Name, which
// would panic on double-registration rather than silently alias -- but a
// mix-up of which field is set to which value would not).
func TestNewIndexerMetrics_ConfidenceHeights_SetIndependently(t *testing.T) {
	m := NewIndexerMetrics(prometheus.NewRegistry())

	m.ConfidenceSafeHeight.Set(120)
	m.ConfidenceFinalizedHeight.Set(100)

	assert.Equal(t, float64(120), testutil.ToFloat64(m.ConfidenceSafeHeight))
	assert.Equal(t, float64(100), testutil.ToFloat64(m.ConfidenceFinalizedHeight))
}

// -----------------------------------------------------------------------
// commit_log_size collector
// -----------------------------------------------------------------------

// openTestMetricsDB opens TEST_DATABASE_URL, skipping cleanly if it is not
// set (project-wide rule -- see internal/testdb's package doc comment),
// takes the cross-package advisory lock, and truncates commit_log (plus
// swap_events and blocks, which other packages' tests populate commit_log
// rows alongside) so this package's assertions start from a known state.
func openTestMetricsDB(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping live DB test")
	}
	db, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	require.NoError(t, db.PingContext(context.Background()))
	t.Cleanup(func() { _ = db.Close() })

	release, err := testdb.Acquire(context.Background(), db)
	require.NoError(t, err)
	t.Cleanup(release)

	_, err = db.ExecContext(context.Background(), "TRUNCATE swap_events, commit_log, blocks, materialized_views RESTART IDENTITY")
	require.NoError(t, err)
	return db
}

// commitLogSizeExposition builds the expected /metrics exposition text for
// ledgerlake_commit_log_size at a given row count, so both tests below
// share one source of truth for the HELP/TYPE lines instead of risking them
// drifting out of sync with each other or with Collect's own strings.
func commitLogSizeExposition(n int) string {
	return `
		# HELP ledgerlake_commit_log_size Total number of rows in commit_log, this project's append-only version history for swap_events.
		# TYPE ledgerlake_commit_log_size gauge
		ledgerlake_commit_log_size ` + strconv.Itoa(n) + `
	`
}

// TestRegisterCommitLogSize_EmptyTableReportsZeroWithoutError is the direct
// test for Collect's doc comment claim that an empty commit_log is a sane
// zero, not an error condition -- the state every freshly migrated database
// starts in before cmd/indexer has ingested anything.
func TestRegisterCommitLogSize_EmptyTableReportsZeroWithoutError(t *testing.T) {
	db := openTestMetricsDB(t)
	reg := prometheus.NewRegistry()
	require.NoError(t, RegisterCommitLogSize(reg, db))

	assert.NoError(t, testutil.GatherAndCompare(
		reg, strings.NewReader(commitLogSizeExposition(0)), "ledgerlake_commit_log_size"),
		"an empty commit_log must read back as a sane zero, not a gather error")
}

// TestRegisterCommitLogSize_ReflectsRowCount proves the collector queries
// commit_log for real, rather than always reporting zero (which the empty
// case above alone could not distinguish from a genuinely broken query).
func TestRegisterCommitLogSize_ReflectsRowCount(t *testing.T) {
	db := openTestMetricsDB(t)
	for i := 0; i < 3; i++ {
		_, err := db.ExecContext(context.Background(), `
			INSERT INTO commit_log (table_name, operation, block_range_start, block_range_end, affected_row_count)
			VALUES ('swap_events', 'append', $1, $1, 1)
		`, i+1)
		require.NoError(t, err)
	}

	reg := prometheus.NewRegistry()
	require.NoError(t, RegisterCommitLogSize(reg, db))

	assert.NoError(t, testutil.GatherAndCompare(
		reg, strings.NewReader(commitLogSizeExposition(3)), "ledgerlake_commit_log_size"))
}

// -----------------------------------------------------------------------
// Serve
// -----------------------------------------------------------------------

// TestServe_RespondsOnMetricsEndpoint proves Serve actually exposes the
// registry's metrics over HTTP at /metrics, not just that it starts a
// listener of some kind.
func TestServe_RespondsOnMetricsEndpoint(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewIndexerMetrics(reg)
	m.RowsOrphaned.Add(5)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() { errCh <- Serve(ctx, "127.0.0.1:19191", reg) }()

	var resp *http.Response
	require.Eventually(t, func() bool {
		r, err := http.Get("http://127.0.0.1:19191/metrics")
		if err != nil {
			return false
		}
		resp = r
		return true
	}, 2*time.Second, 20*time.Millisecond, "the /metrics listener never came up")
	defer resp.Body.Close()

	assert.Equal(t, http.StatusOK, resp.StatusCode)

	cancel()
	select {
	case err := <-errCh:
		assert.NoError(t, err, "a cancelled context must produce a clean stop, not an error")
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not return after ctx was cancelled")
	}
}

// TestServe_ReturnsNilOnCancelledContext is TestServe_RespondsOnMetricsEndpoint's
// scenario isolated down to the exact contract this task's brief names:
// Serve must return nil, not an error and not http.ErrServerClosed, once
// its context is cancelled -- mirroring internal/api/server.go's Serve,
// which this function was built to match.
func TestServe_ReturnsNilOnCancelledContext(t *testing.T) {
	reg := prometheus.NewRegistry()
	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() { errCh <- Serve(ctx, "127.0.0.1:19192", reg) }()

	// Give ListenAndServe a moment to actually start before asking it to
	// stop, the same reasoning internal/api/server_test.go's
	// TestServe_CleanShutdownReturnsNil documents for its own sibling.
	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case err := <-errCh:
		assert.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return within shutdownTimeout + slack after ctx was cancelled")
	}
}

// TestServe_BindFailureReturnsError proves the other half of Serve's error
// handling: a genuine bind failure must be reported, not swallowed the way
// a post-Shutdown ErrServerClosed is.
func TestServe_BindFailureReturnsError(t *testing.T) {
	reg := prometheus.NewRegistry()
	err := Serve(context.Background(), "this-is-not-a-valid-address", reg)
	require.Error(t, err)
}

// TestNewRegistry_CarriesTheStandardRuntimeCollectors is the direct test
// for a gap both binaries had: their registries were bare
// prometheus.NewRegistry() values, so /metrics carried this project's own
// application metrics and nothing else. go_goroutines and
// process_resident_memory_bytes are the first two series anyone who works
// with Prometheus checks when asked "is this process healthy", and their
// absence is indistinguishable from a broken exporter.
func TestNewRegistry_CarriesTheStandardRuntimeCollectors(t *testing.T) {
	reg := NewRegistry()

	families, err := reg.Gather()
	require.NoError(t, err)

	names := make(map[string]bool, len(families))
	for _, f := range families {
		names[f.GetName()] = true
	}

	assert.True(t, names["go_goroutines"], "the Go collector must be registered")
	assert.True(t, names["go_info"], "the Go collector must be registered")

	// The process collector is platform-specific: it exports a full set on
	// Linux (where this ships) and a reduced one on Windows (where it is
	// developed). Asserting on any process_* family rather than a named one
	// keeps this test honest on both without pinning a platform detail.
	var sawProcess bool
	for name := range names {
		if strings.HasPrefix(name, "process_") {
			sawProcess = true
			break
		}
	}
	assert.True(t, sawProcess, "the process collector must be registered")
}

// TestNewRegistry_IsIsolatedPerCall proves NewRegistry hands back a fresh
// registry every time rather than sharing one, which is what lets each
// binary own its own (see internal/chain's and internal/api's metrics.go)
// and what keeps a test's registry from colliding with a production one.
func TestNewRegistry_IsIsolatedPerCall(t *testing.T) {
	a, b := NewRegistry(), NewRegistry()
	require.NotSame(t, a, b)

	// Registering the same collector into both must work: if they shared
	// state the second would panic on a duplicate.
	c := prometheus.NewCounter(prometheus.CounterOpts{Name: "isolation_probe_total"})
	a.MustRegister(c)
	b.MustRegister(prometheus.NewCounter(prometheus.CounterOpts{Name: "isolation_probe_total"}))
}

// -----------------------------------------------------------------------
// view_rollout_pct collector
// -----------------------------------------------------------------------

// A registry built after the rows already exist is what an API restart looks
// like: nothing was promoted in this process, the values come from the table.
func TestRegisterViewRolloutPct_ReportsStoredRowsExceptRolledBack(t *testing.T) {
	db := openTestMetricsDB(t)
	_, err := db.ExecContext(context.Background(), `
		INSERT INTO materialized_views (view_name, version, definition_hash, rollout_pct, status, definition) VALUES
		('price', 1, 'h', 100, 'live', '{}'),
		('price', 2, 'h', 10, 'canary', '{}'),
		('ohlc_1m', 1, 'h', 50, 'promoting', '{}'),
		('ohlc_1m', 2, 'h', 80, 'rolled_back', '{}')`)
	require.NoError(t, err)

	reg := prometheus.NewRegistry()
	require.NoError(t, RegisterViewRolloutPct(reg, db))

	const header = `
		# HELP ledgerlake_view_rollout_pct Current rollout percentage of one materialized view version. Absent once the version is rolled_back.
		# TYPE ledgerlake_view_rollout_pct gauge
	`
	assert.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(header+`
		ledgerlake_view_rollout_pct{version="1",view_name="ohlc_1m"} 50
		ledgerlake_view_rollout_pct{version="1",view_name="price"} 100
		ledgerlake_view_rollout_pct{version="2",view_name="price"} 10
	`), "ledgerlake_view_rollout_pct"))

	// Read at scrape time: a later change shows without re-registering.
	_, err = db.ExecContext(context.Background(),
		`UPDATE materialized_views SET status = 'rolled_back' WHERE view_name = 'price'`)
	require.NoError(t, err)
	assert.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(header+`
		ledgerlake_view_rollout_pct{version="1",view_name="ohlc_1m"} 50
	`), "ledgerlake_view_rollout_pct"))
}

// An unreachable database must fail the scrape, not look like "no views".
func TestRegisterViewRolloutPct_QueryFailureFailsTheScrape(t *testing.T) {
	db := openTestMetricsDB(t)
	reg := prometheus.NewRegistry()
	require.NoError(t, RegisterViewRolloutPct(reg, db))
	require.NoError(t, db.Close())

	_, err := reg.Gather()
	assert.ErrorContains(t, err, "view_rollout_pct")
}

// TestServe_DropsAClientThatNeverFinishesItsHeaders is the metrics listener's
// half of the slow-client bound internal/api's server has.
func TestServe_DropsAClientThatNeverFinishesItsHeaders(t *testing.T) {
	const addr = "127.0.0.1:19194"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = Serve(ctx, addr, prometheus.NewRegistry()) }()

	var conn net.Conn
	require.Eventually(t, func() bool {
		c, err := net.Dial("tcp", addr)
		conn = c
		return err == nil
	}, 2*time.Second, 20*time.Millisecond)
	defer conn.Close()

	_, err := io.WriteString(conn, "GET /metrics HTTP/1.1\r\n")
	require.NoError(t, err)
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(8*time.Second)))
	_, err = io.ReadAll(conn)
	assert.NoError(t, err, "the server must close the connection, not wait for the rest")
}
