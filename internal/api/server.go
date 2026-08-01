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
//	GET  /reorgs                       commit_log rows a reorg produced (rollback/restore)
//	GET  /views                        every registered materialized view version
//	GET  /views/{name}/output          computed windows for one (name, version); ?version= required
//	POST /views/{name}/promote         advance a view version's rollout percentage
//	POST /views/{name}/rollback        retire a view version, with a required reason
//	POST /query                        run one read-only SELECT against swap_events
//
// # Every route either reads, or drives the control plane — nothing else
//
// The GET routes read from Postgres and nothing more. The two POST
// /views/... routes do not write to materialized_views directly: they call
// internal/control, which is the only code in this project that decides
// whether a requested rollout transition is legal (see that package's doc
// comment for the state graph it enforces). /query is read-only by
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
// matching status code — never plain text, and never an HTML error page.
// A 4xx message is always safe to show a caller: it is either this
// package's own input validation, or a message internal/query or
// internal/control specifically wrote to be shown to whoever asked (see
// query_handler.go and views_handler.go for how each classifies its
// errors using sentinel errors rather than string matching). A 5xx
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

// Server holds what the HTTP handlers need and owns the chi router that
// wires routes to them.
type Server struct {
	DB     *sql.DB
	Store  *store.Store
	Mux    *chi.Mux
	logger *slog.Logger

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
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)

	s := &Server{
		DB:      db,
		Store:   &store.Store{DB: db},
		Mux:     r,
		logger:  logger,
		Metrics: DefaultMetrics,
	}

	r.Get("/health", s.Health)
	// Served from DefaultMetricsRegistry directly, not from s.Metrics: the
	// registry is the stable, long-lived object promhttp.HandlerFor needs
	// (it gathers at request time, from whatever is registered against it
	// right now), whereas s.Metrics can be swapped after construction via
	// SetMetrics -- a test does exactly that to get an isolated instance to
	// assert against, without wanting its promote/rollback calls to also
	// start showing up on this route.
	r.Handle("/metrics", promhttp.HandlerFor(DefaultMetricsRegistry, promhttp.HandlerOpts{}))
	r.Get("/events", s.ListEvents)
	r.Get("/events/{as_of_block}", s.ListEventsAsOf)
	r.Get("/tables/{name}", s.GetTable)
	r.Get("/reorgs", s.ListReorgs)
	r.Get("/views", s.ListViews)
	r.Get("/views/{name}/output", s.ListViewOutput)
	r.Post("/views/{name}/promote", s.PromoteView)
	r.Post("/views/{name}/rollback", s.RollbackView)
	r.Post("/query", s.RunQuery)

	return s
}

// Health is a liveness probe: it reports the process is up and routing
// requests. It deliberately does not touch the database — a DB outage
// should surface as the specific endpoint failing (as a logged 500), not
// as every health check failing too, which would make a liveness probe
// and a readiness probe indistinguishable.
func (s *Server) Health(w http.ResponseWriter, _ *http.Request) {
	s.writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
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
	srv := &http.Server{Addr: addr, Handler: s.Mux}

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
