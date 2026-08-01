package api

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestHealth_ReturnsOKWithoutTouchingTheDatabase proves /health answers
// even against a server whose DB handle would fail any real query — the
// whole point of a liveness probe is to answer independently of whatever
// else might be broken.
func TestHealth_ReturnsOKWithoutTouchingTheDatabase(t *testing.T) {
	// A *sql.DB that opens lazily and has never been pinged is exactly what
	// this test needs: a DB handle that would error the instant a handler
	// tried to use it, proving Health never does.
	s := NewServer(nil, nil)

	rec := doRequest(s, http.MethodGet, "/health", nil)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "application/json; charset=utf-8", rec.Header().Get("Content-Type"))

	var body map[string]string
	decodeBody(t, rec, &body)
	assert.Equal(t, "ok", body["status"])
}

// TestMetricsRoute_ServesPrometheusExposition proves NewServer's router
// actually exposes /metrics (this task's requirement that cmd/api's
// existing router, not a second listener, carries it) and that it reflects
// DefaultMetricsRegistry -- the registry Server.Metrics and
// RegisterCommitLogSize both write into in production -- rather than an
// unrelated or empty gatherer wired in by mistake.
func TestMetricsRoute_ServesPrometheusExposition(t *testing.T) {
	DefaultMetrics.ViewRolloutPct.WithLabelValues("test_metrics_route", "1").Set(42)
	t.Cleanup(func() { DefaultMetrics.ViewRolloutPct.DeleteLabelValues("test_metrics_route", "1") })

	s := NewServer(nil, nil)
	rec := doRequest(s, http.MethodGet, "/metrics", nil)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(),
		`ledgerlake_view_rollout_pct{version="1",view_name="test_metrics_route"} 42`)
}

// TestUnknownRoute_Returns404 pins that this router does not silently
// fall through to a default handler for a path nothing here registers.
func TestUnknownRoute_Returns404(t *testing.T) {
	s := NewServer(nil, nil)
	rec := doRequest(s, http.MethodGet, "/no/such/route", nil)
	assert.Equal(t, http.StatusNotFound, rec.Code)
}

// TestWrongMethod_Returns405 proves the router enforces which HTTP method
// each route accepts — POSTing to a GET-only route (or vice versa) must
// not silently succeed as if the method didn't matter.
func TestWrongMethod_Returns405(t *testing.T) {
	s := NewServer(nil, nil)
	rec := doRequest(s, http.MethodPost, "/events", nil)
	assert.Equal(t, http.StatusMethodNotAllowed, rec.Code)
}

// TestServe_CleanShutdownReturnsNil is the direct test for defect 6: a
// cancelled context must make Serve return nil, not the
// http.ErrServerClosed that http.Server.ListenAndServe always returns
// after Shutdown -- which the brief this package replaces propagated as a
// fatal error via log.Fatal(srv.Serve(...)), turning every clean SIGTERM
// into a logged crash and a non-zero exit.
//
// ":0" asks the OS for an ephemeral port so this test cannot collide with
// anything else bound to a fixed port, on this machine or in a parallel
// test run.
func TestServe_CleanShutdownReturnsNil(t *testing.T) {
	s := NewServer(nil, nil)
	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() { errCh <- s.Serve(ctx, ":0") }()

	// Give ListenAndServe a moment to actually start listening before
	// asking it to stop -- cancelling immediately would race Serve's own
	// two-branch select (the errCh-from-ListenAndServe branch versus the
	// ctx.Done() branch) and could exercise the wrong path.
	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case err := <-errCh:
		assert.NoError(t, err, "a clean shutdown must never be reported as an error")
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return within shutdownTimeout + slack after ctx was cancelled")
	}
}

// TestServe_BindFailureReturnsError proves the other half of Serve's
// error handling still works: a genuine failure to bind (as opposed to a
// requested shutdown) must be reported as an error, not swallowed the
// way a post-Shutdown ErrServerClosed is.
func TestServe_BindFailureReturnsError(t *testing.T) {
	s := NewServer(nil, nil)
	err := s.Serve(context.Background(), "this-is-not-a-valid-address")
	require.Error(t, err)
}
