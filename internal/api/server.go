// Package api is LedgerLake's HTTP surface: it turns the Delta-Lake-style
// commit log, time travel, schema evolution, reorg handling and
// canary/promote/rollback control plane built in earlier tasks into
// endpoints a human, a script, or a dashboard can hit with plain HTTP.
//
// # Route map
//
//	GET  /health                       liveness probe
//	GET  /events                       the most recent canonical swap events
//	GET  /events/{as_of_block}         swap events as of a block height (see store.TableAsOfBlock)
//	GET  /tables/{name}                row count + latest commit for one tracked table
//	GET  /reorgs                       commit_log rows with operation rollback|restore
//	GET  /views                        every registered materialized view version
//	POST /views                        register a new version of a view definition
//	GET  /views/{name}/output          computed windows for one (name, version); ?version= required
//	POST /views/{name}/promote         advance a view version's rollout percentage
//	POST /views/{name}/rollback        retire a view version, with a required reason
//	POST /query                        run one read-only SELECT against swap_events
//
// # Every route either reads, or drives the control plane — nothing else
//
// The GET routes read from Postgres and nothing more. POST /views is the
// control plane's entry point: it calls views.Register, which mints a new
// version of a definition at 'canary'/10% and is the only way a row reaches
// materialized_views. The two POST /views/{name}/... routes do not write to
// materialized_views directly: they call internal/control, which is the only
// code in this project that decides whether a requested rollout transition
// is legal (see that package's doc comment for the state graph it
// enforces) — registration has no transition to judge, which is why it is
// the one control-plane route that goes straight to internal/views. /query
// is read-only by
// construction — internal/query's grammar has no INSERT, UPDATE or DELETE
// production, so there is nothing for it to mutate even given adversarial
// input. Nothing in this package ever opens a write transaction against
// swap_events, commit_log or blocks; those stay owned by cmd/indexer's
// ingestion pipeline.
//
// # No authentication
//
// This is a local-first demo project, run against a single operator's own
// database, and there is deliberately no auth layer here — that is a scope
// decision, not an oversight. A real deployment would put this behind
// whatever the operator's environment already provides (a reverse proxy, a
// service mesh, mTLS) rather than this package reinventing one badly.
// Adding auth, pagination beyond what internal/query already enforces,
// websockets or metrics are all explicitly out of scope for this task; see
// this task's report.
//
// # Error shape
//
// Every non-2xx response is a JSON body `{"error": "<message>"}` with a
// matching status code — never plain text, never an HTML error page, and
// never an empty body. That last case is the one an off-the-shelf recovery
// middleware would have left as an exception, which is why this package
// carries its own (see jsonRecoverer): an unrecovered panic answers with
// the same shape as every other 5xx.
// A 4xx message is always safe to show a caller: it is either this
// package's own input validation, or a message internal/query or
// internal/control specifically wrote to be shown to whoever asked (see
// query_handler.go and views_handler.go for how each classifies its
// errors using sentinel errors rather than string matching). One exception to
// "written to be shown": when Postgres itself refuses a value in a query (a
// bad timestamp, say), its message for that value passes through. A 5xx
// message is always the fixed string "internal server error" — the real
// error is logged server-side and never reaches the response body, so a
// database outage, a SQL syntax mistake in this package's own code, or a
// leaked connection string can never surface in an HTTP response. See
// response.go's writeError.
package api

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"miniedge/blockchain/internal/metrics"
	"miniedge/blockchain/internal/store"
)

// shutdownTimeout bounds how long Serve waits for in-flight requests to
// drain once its context is cancelled. Every handler in this package does
// at most a few short database round trips, so this is generous headroom,
// not a number chosen to matter day to day — what it exists to prevent is
// an operator's Ctrl-C hanging forever because one connection never
// closes. Without a bound, http.Server.Shutdown waits indefinitely.
const shutdownTimeout = 10 * time.Second

// Bounds on a slow or idle client. There is deliberately no WriteTimeout: a
// full row-cap response to a slow reader is legitimate and must not be cut.
const (
	readHeaderTimeout = 5 * time.Second
	readTimeout       = 30 * time.Second
	idleTimeout       = 60 * time.Second // longer than a Prometheus scrape interval
)

// Server holds what the HTTP handlers need and owns the chi router that
// wires routes to them.
type Server struct {
	DB     *sql.DB
	Store  *store.Store
	Mux    *chi.Mux
	logger *slog.Logger

	// queryDeadline bounds the database work of one GET request.
	queryDeadline time.Duration

	// Metrics is where PromoteView and RollbackView record
	// ViewRolloutPct. NewServer wires it to DefaultMetrics; a test that
	// wants an isolated registry (see internal/metrics' own doc comment
	// on why prometheus.DefaultRegisterer -- and, by extension,
	// DefaultMetricsRegistry -- is never the right choice for a test
	// asserting on specific values) calls SetMetrics with its own
	// metrics.NewAPIMetrics(prometheus.NewRegistry()) instead.
	Metrics *metrics.APIMetrics
}

// NewServer builds a Server with every route registered and ready to
// serve.
//
// logger may be nil; NewServer falls back to slog.Default() so a test that
// does not care where log output goes does not have to construct one.
func NewServer(db *sql.DB, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}

	r := chi.NewRouter()

	s := &Server{
		DB:            db,
		Store:         &store.Store{DB: db},
		Mux:           r,
		logger:        logger,
		Metrics:       DefaultMetrics,
		queryDeadline: queryTimeout,
	}

	r.Use(middleware.Logger)
	// s.jsonRecoverer, not chi's middleware.Recoverer — see its doc comment.
	// It is registered against s rather than as a bare function because it
	// answers with this package's own error shape, which means it needs the
	// same logger and writeError every handler uses.
	r.Use(s.jsonRecoverer)

	r.Get("/health", s.Health)
	// Served from DefaultMetricsRegistry directly, not from s.Metrics: the
	// registry is the stable, long-lived object promhttp.HandlerFor needs
	// (it gathers at request time, from whatever is registered against it
	// right now), whereas s.Metrics can be swapped after construction via
	// SetMetrics -- a test does exactly that to get an isolated instance to
	// assert against, without wanting its promote/rollback calls to also
	// start showing up on this route.
	r.Handle("/metrics", promhttp.HandlerFor(DefaultMetricsRegistry, promhttp.HandlerOpts{}))
	// The POST routes set their own deadlines in their handlers.
	r.Group(func(r chi.Router) {
		r.Use(s.withQueryDeadline)
		r.Get("/events", s.ListEvents)
		r.Get("/events/{as_of_block}", s.ListEventsAsOf)
		r.Get("/tables/{name}", s.GetTable)
		r.Get("/reorgs", s.ListReorgs)
		r.Get("/views", s.ListViews)
		r.Get("/views/{name}/output", s.ListViewOutput)
	})
	r.Post("/views", s.RegisterView)
	r.Post("/views/{name}/promote", s.PromoteView)
	r.Post("/views/{name}/rollback", s.RollbackView)
	r.Post("/query", s.RunQuery)

	r.NotFound(func(w http.ResponseWriter, _ *http.Request) {
		s.writeError(w, http.StatusNotFound, "not found", nil)
	})
	r.MethodNotAllowed(s.methodNotAllowed)

	return s
}

// methodNotAllowed rebuilds the Allow header, which chi only sets from its own
// default handler and not from a custom one.
func (s *Server) methodNotAllowed(w http.ResponseWriter, r *http.Request) {
	path := r.URL.RawPath // what chi routes on, when set
	if path == "" {
		path = r.URL.Path
	}
	for _, m := range []string{http.MethodGet, http.MethodPost} {
		if s.Mux.Match(chi.NewRouteContext(), m, path) {
			w.Header().Add("Allow", m)
		}
	}
	s.writeError(w, http.StatusMethodNotAllowed, "method not allowed", nil)
}

// withQueryDeadline cancels a read's database work after s.queryDeadline; the
// handler then reports the failed query as any other server-side failure.
func (s *Server) withQueryDeadline(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), s.queryDeadline)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// Health is a liveness probe: it reports the process is up and routing
// requests. It deliberately does not touch the database — a DB outage
// should surface as the specific endpoint failing (as a logged 500), not
// as every health check failing too, which would make a liveness probe
// and a readiness probe indistinguishable.
func (s *Server) Health(w http.ResponseWriter, _ *http.Request) {
	s.writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// jsonRecoverer turns an unrecovered panic in any handler into this
// package's one error shape — a 500 carrying `{"error": "internal server
// error"}` — instead of the bare, bodiless 500 chi's middleware.Recoverer
// answers with.
//
// # Why not chi's Recoverer
//
// This package's contract (see the package doc comment's "Error shape") is
// that *every* non-2xx response is a JSON error object. middleware.Recoverer
// is the one thing in the stack that could break that promise: it logs the
// panic and calls w.WriteHeader(500) with no body at all, so a client that
// only knows how to parse `{"error": ...}` gets an empty document from the
// one response it is least equipped to handle. Wrapping it would not help —
// it has already written the status line by the time it returns — so the
// recovery is done here instead, which is a dozen lines and makes the
// documented claim true with no exception clause attached to it.
//
// # What it deliberately does not do
//
//   - It does not put the panic value in the body. A panic string routinely
//     carries internals (a driver error, a SQL fragment, a connection
//     string), which is exactly what writeError refuses to leak for every
//     other 5xx. The full value and stack go to the log, where they belong.
//   - It does not write anything once the handler has already started the
//     response. Appending an error object to a body that is partly on the
//     wire produces invalid JSON under a 200 status — strictly worse than a
//     truncated body — and the status line cannot be taken back. This is the
//     same reasoning rowsToMaps follows by materializing before it writes.
//   - It does not swallow http.ErrAbortHandler. net/http documents that
//     sentinel as a handler deliberately aborting the connection, and the
//     server suppresses its stack trace; converting it into a 500 body would
//     turn an intentional abort into a fabricated response.
func (s *Server) jsonRecoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		defer func() {
			rvr := recover()
			if rvr == nil {
				return
			}
			if rvr == http.ErrAbortHandler {
				panic(rvr)
			}
			s.logger.Error("api: recovered panic",
				"err", fmt.Sprintf("%v", rvr),
				"method", r.Method, "path", r.URL.Path,
				"stack", string(debug.Stack()))
			// Status() is 0 until something writes a status line, which is
			// chi's WrapResponseWriter's way of answering "has this response
			// already started". Anything non-zero means the handler got far
			// enough to commit to a status before it panicked.
			if ww.Status() != 0 {
				return
			}
			s.writeError(ww, http.StatusInternalServerError, "", fmt.Errorf("panic: %v", rvr))
		}()
		next.ServeHTTP(ww, r)
	})
}

// SetMetrics overrides the APIMetrics instance PromoteView/RollbackView
// write ViewRolloutPct into. See the Metrics field's doc comment for why a
// test calls this instead of relying on the DefaultMetrics NewServer wires
// in automatically.
func (s *Server) SetMetrics(m *metrics.APIMetrics) {
	s.Metrics = m
}

// Serve runs the HTTP server until ctx is cancelled, then shuts it down
// gracefully and returns nil — a clean stop is not a failure, and a caller
// must not log.Fatal on it.
//
// http.Server.ListenAndServe always returns http.ErrServerClosed once
// Shutdown has been called, even on a perfectly clean stop; treating that
// as a generic error (what the brief this package replaces did, via
// log.Fatal(srv.Serve(...))) makes every SIGTERM look like a crash in the
// logs and exits non-zero under a supervisor that expects 0 for "asked to
// stop, stopped." Serve distinguishes the two cases explicitly instead.
//
// Shutdown itself is bounded by shutdownTimeout via a background context
// rather than being handed ctx (which is already Done by the time
// Shutdown is called, and Shutdown would return immediately without
// waiting for anything) or context.Background() unbounded.
func (s *Server) Serve(ctx context.Context, addr string) error {
	srv := &http.Server{Addr: addr, Handler: s.Mux,
		ReadHeaderTimeout: readHeaderTimeout, ReadTimeout: readTimeout, IdleTimeout: idleTimeout}

	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()

	select {
	case err := <-errCh:
		// The server exited on its own before anything asked it to — most
		// likely a bind failure (the port is taken, or the address is
		// invalid). That is a genuine error and must be reported as one,
		// not swallowed the way a post-Shutdown ErrServerClosed is below.
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("api: graceful shutdown: %w", err)
		}
		// Drain the ListenAndServe goroutine so it cannot leak. On a clean
		// Shutdown this is always http.ErrServerClosed, which is success
		// from this function's point of view, not a fatal error to
		// propagate.
		if err := <-errCh; err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}
