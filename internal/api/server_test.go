package api

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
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
// DefaultMetricsRegistry -- the registry cmd/api
// registers its collectors against in production -- rather than an
// unrelated or empty gatherer wired in by mistake.
func TestMetricsRoute_ServesPrometheusExposition(t *testing.T) {
	g := prometheus.NewGauge(prometheus.GaugeOpts{Name: "test_metrics_route", Help: "test"})
	g.Set(42)
	require.NoError(t, DefaultMetricsRegistry.Register(g))
	t.Cleanup(func() { DefaultMetricsRegistry.Unregister(g) })

	s := NewServer(nil, nil)
	rec := doRequest(s, http.MethodGet, "/metrics", nil)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), "test_metrics_route 42")
}

// TestUnknownRoute_Returns404 pins that this router does not silently
// fall through to a default handler for a path nothing here registers.
func TestUnknownRoute_Returns404(t *testing.T) {
	s := NewServer(nil, nil)
	rec := doRequest(s, http.MethodGet, "/no/such/route", nil)
	assert.Equal(t, http.StatusNotFound, rec.Code)
	assert.Equal(t, "application/json; charset=utf-8", rec.Header().Get("Content-Type"))
	assert.JSONEq(t, `{"error":"not found"}`, rec.Body.String())
}

// TestWrongMethod_Returns405 proves the router enforces which HTTP method
// each route accepts — POSTing to a GET-only route (or vice versa) must
// not silently succeed as if the method didn't matter.
func TestWrongMethod_Returns405(t *testing.T) {
	s := NewServer(nil, nil)
	for path, allow := range map[string][]string{
		"/events":               {"GET"},
		"/query":                {"POST"},
		"/views":                {"GET", "POST"},
		"/views/price/rollback": {"POST"},
	} {
		rec := doRequest(s, http.MethodDelete, path, nil)
		assert.Equal(t, http.StatusMethodNotAllowed, rec.Code, path)
		assert.Equal(t, allow, rec.Header().Values("Allow"), path)
		assert.JSONEq(t, `{"error":"method not allowed"}`, rec.Body.String(), path)
	}
}

// TestRecoverer_PanicProducesTheOneErrorShape is the direct test for the
// exception this package's "every non-2xx is {"error": "..."}" claim used
// to carry silently. chi's middleware.Recoverer answers an unrecovered
// panic with a bare 500 and an empty body, which is the one response shape
// a client could receive that is neither JSON nor documented. jsonRecoverer
// replaces it, so the claim is now true without an exception clause.
func TestRecoverer_PanicProducesTheOneErrorShape(t *testing.T) {
	s := &Server{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}

	h := s.jsonRecoverer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("a handler bug that reached the top of the stack")
	}))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/boom", nil))

	require.Equal(t, http.StatusInternalServerError, rec.Code)
	assert.Equal(t, "application/json; charset=utf-8", rec.Header().Get("Content-Type"))

	var body errorBody
	decodeBody(t, rec, &body)
	// The panic value must never reach the client, for the same reason
	// writeError discards every 5xx message: a panic string routinely
	// carries internals (a DSN, a SQL fragment, a nil-map address).
	assert.Equal(t, genericServerError, body.Error)
	assert.NotContains(t, rec.Body.String(), "handler bug")
}

// TestRecoverer_PanicAfterAPartialWriteDoesNotCorruptTheResponse covers the
// other half: once a handler has already written a status line and some
// bytes, there is no way to turn the response into a clean 500 any more.
// Appending an error object to a body that is already partly on the wire
// would produce invalid JSON under a success status, which is strictly
// worse than a truncated body. The panic is still logged.
func TestRecoverer_PanicAfterAPartialWriteDoesNotCorruptTheResponse(t *testing.T) {
	s := &Server{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}

	h := s.jsonRecoverer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`[{"id":1}`))
		panic("boom after the header went out")
	}))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/boom", nil))

	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, `[{"id":1}`, rec.Body.String(), "nothing may be appended after the response started")
}

// TestRecoverer_AbortHandlerIsNotSwallowed keeps http.ErrAbortHandler
// behaving the way net/http documents it: a handler panicking with that
// sentinel is deliberately aborting the connection, and the server's own
// recovery is supposed to see it (and suppress the stack trace), so this
// middleware must re-panic rather than convert it into a 500 body.
func TestRecoverer_AbortHandlerIsNotSwallowed(t *testing.T) {
	s := &Server{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}

	h := s.jsonRecoverer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(http.ErrAbortHandler)
	}))

	assert.PanicsWithValue(t, http.ErrAbortHandler, func() {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/abort", nil))
	})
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

// TestServe_DropsAClientThatNeverFinishesItsHeaders proves a stalled client
// cannot hold a connection open forever.
func TestServe_DropsAClientThatNeverFinishesItsHeaders(t *testing.T) {
	const addr = "127.0.0.1:19193"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = NewServer(nil, nil).Serve(ctx, addr) }()

	var conn net.Conn
	require.Eventually(t, func() bool {
		c, err := net.Dial("tcp", addr)
		conn = c
		return err == nil
	}, 2*time.Second, 20*time.Millisecond)
	defer conn.Close()

	_, err := io.WriteString(conn, "GET /health HTTP/1.1\r\n")
	require.NoError(t, err)
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(8*time.Second)))
	_, err = io.ReadAll(conn)
	assert.NoError(t, err, "the server must close the connection, not wait for the rest")
}

// TestReadRoutes_GiveUpAtTheQueryDeadline locks every table the GET routes read,
// so each query blocks until its deadline: a server-side failure, not a 400.
func TestReadRoutes_GiveUpAtTheQueryDeadline(t *testing.T) {
	s := openTestServer(t)
	s.queryDeadline = 200 * time.Millisecond

	tx, err := s.DB.BeginTx(context.Background(), nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	_, err = tx.Exec("LOCK TABLE swap_events, commit_log, materialized_views, view_output IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)

	for _, path := range []string{
		"/events", "/events/5", "/tables/swap_events", "/reorgs", "/views", "/views/price/output?version=1",
	} {
		done := make(chan *httptest.ResponseRecorder, 1)
		go func() { done <- doRequest(s, http.MethodGet, path, nil) }()
		select {
		case rec := <-done:
			assert.Equal(t, http.StatusInternalServerError, rec.Code, path)
			assert.JSONEq(t, `{"error":"internal server error"}`, rec.Body.String(), path)
		case <-time.After(3 * time.Second):
			_ = tx.Rollback()
			<-done
			t.Fatalf("%s had no query deadline", path)
		}
	}
}
