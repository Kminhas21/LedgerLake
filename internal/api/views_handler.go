package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-chi/chi/v5"

	"miniedge/blockchain/internal/control"
	"miniedge/blockchain/internal/query"
	"miniedge/blockchain/internal/views"
)

// maxControlBodyBytes bounds a promote/rollback request body. These bodies
// are two or three short fields (a version number, a percentage, a reason
// string); see decodeJSONBody's comment for why a bound exists at all on
// an unauthenticated server.
const maxControlBodyBytes = 4 << 10

// controlRequestTimeout bounds how long a promote/rollback request may
// hold its transaction open. Both control.Promote and control.Rollback do
// one read and one compare-and-swap write inside a single transaction —
// there is no reason for that to ever take long, and a bound keeps a stuck
// connection from holding a transaction (and the row lock it takes) open
// indefinitely.
const controlRequestTimeout = 10 * time.Second

// validText reports whether s can be stored in or compared with a Postgres
// text column: valid UTF-8 (a path can carry any byte) and no NUL.
func validText(s string) bool {
	return utf8.ValidString(s) && strings.IndexByte(s, 0) < 0
}

const invalidViewName = "view name must be valid UTF-8 without NUL bytes"

// ListViews returns every registered (view_name, version) row from
// materialized_views — the full rollout history, not only whichever
// version is currently live. Which versions were tried, promoted and
// retired, and why, is exactly the audit trail this table exists to keep
// (internal/views' package doc comment), so listing only the live row
// would throw that history away on the way out.
func (s *Server) ListViews(w http.ResponseWriter, r *http.Request) {
	rows, err := s.DB.QueryContext(r.Context(), `
		SELECT view_name, version, status, rollout_pct, rollback_reason,
		       promoted_at, created_at
		FROM materialized_views
		ORDER BY view_name, version
	`)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "", err)
		return
	}
	defer rows.Close()
	s.writeRows(w, rows)
}

// registerRequest is POST /views' body. It mirrors views.Definition field
// for field rather than reusing that type directly, so the wire format this
// endpoint accepts is pinned here and cannot drift silently if Definition
// grows an internal field that has no business being caller-supplied.
type registerRequest struct {
	ViewName string          `json:"view_name"`
	Kind     string          `json:"kind"`
	Params   json.RawMessage `json:"params"`
}

// RegisterView registers a new version of a view definition, starting at
// 'canary' and views' initial rollout percentage, and returns 201 with the
// version number it was assigned.
//
// # Why this route exists at all
//
// It is the control plane's entry point. materialized_views is keyed
// (view_name, version), and every other route in this file — /views,
// .../output, .../promote, .../rollback — can only act on a row that
// already exists. Without this handler, views.Register had no caller in
// either binary, so nothing a person could run was capable of putting a
// row in that table: the promote/rollback endpoints were reachable code
// with an unreachable precondition, and the walkthrough in the project
// README started from a state no reader could get to.
//
// # Why this one calls internal/views directly
//
// PromoteView's doc comment explains at length why this package must never
// call internal/views for a rollout change: internal/control owns whether a
// transition is *legal*, and going around it would let a rolled-back
// version be revived. Registration has no such concern — there is no prior
// state to transition from. A new version always starts at 'canary', which
// internal/control's own transition table names as the only legal entry
// point, and internal/control has no Register of its own to route through.
// So this is the one control-plane route that goes straight to
// internal/views, and it does so because there is nothing for control to
// decide, not because the boundary is being skipped for convenience.
//
// # Validation
//
// view_name and kind are both required, and kind must name something
// internal/views can actually compute (views.KnownKinds). A definition
// naming a kind no code implements would register successfully, appear in
// GET /views, be promotable all the way to 'live', and never produce a
// single row of output — a registration that looks healthy while measuring
// nothing. Refusing it here, before a transaction is opened, is the same
// ruling internal/query makes about an unrecognised column name: a loud
// error beats a confident wrong answer.
func (s *Server) RegisterView(w http.ResponseWriter, r *http.Request) {
	var req registerRequest
	if !s.decodeJSONBody(w, r, maxControlBodyBytes, &req) {
		return
	}
	if req.ViewName == "" {
		s.writeError(w, http.StatusBadRequest, "view_name is required", nil)
		return
	}
	if !validText(req.ViewName) {
		s.writeError(w, http.StatusBadRequest, "view_name must not contain NUL bytes", nil)
		return
	}
	if !views.KnownKinds[req.Kind] {
		s.writeError(w, http.StatusBadRequest, fmt.Sprintf(
			"kind %q is not one of the view kinds this system can compute: %s",
			req.Kind, strings.Join(views.KindNames(), ", ")), nil)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), controlRequestTimeout)
	defer cancel()

	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "", err)
		return
	}
	defer tx.Rollback() //nolint:errcheck // no-op once committed below

	version, err := views.Register(ctx, tx, views.Definition{
		ViewName: req.ViewName,
		Kind:     req.Kind,
		Params:   req.Params,
	})
	if err != nil {
		// views.Register's own doc comment records the one race it can lose
		// — two concurrent registrations of the same view_name both reading
		// the same MAX(version) — and states that the primary key turns that
		// into a loud unique violation for whichever commits second. There
		// is no sentinel to classify it by, and it is a genuine failure the
		// caller can simply retry, so it takes the same generic 500 as any
		// database error, logged server-side.
		//
		// The exception is params that jsonb itself refuses (a \u0000
		// escape, an oversized number): the caller's mistake, not ours.
		if query.IsDataException(err) {
			s.writeError(w, http.StatusBadRequest,
				"params holds a value the database cannot store (such as \\u0000 or an oversized number)", nil)
			return
		}
		s.writeError(w, http.StatusInternalServerError, "", err)
		return
	}
	if err := tx.Commit(); err != nil {
		s.writeError(w, http.StatusInternalServerError, "", err)
		return
	}

	// No ViewRolloutPct gauge is set here, unlike PromoteView. That series
	// tracks rollout *decisions*; a fresh registration has had none made
	// about it yet, and seeding the gauge at the initial canary percentage
	// would make an untouched registration indistinguishable from one an
	// operator deliberately dialed to 10%.
	s.writeJSON(w, http.StatusCreated, map[string]interface{}{
		"view_name":   req.ViewName,
		"version":     version,
		"status":      string(views.StatusCanary),
		"rollout_pct": views.InitialRolloutPct,
	})
}

// ListViewOutput returns the computed windows for one (view_name, version)
// pair, oldest first.
//
// version is required and comes from the query string rather than being
// defaulted to "whichever version is live" — the same reasoning that puts
// version in the promote/rollback request bodies (see PromoteView's doc
// comment): view_output is keyed by (view_name, version), a canary and a
// live version can both have output at once, and guessing which one a
// caller meant would be exactly the kind of silent substitution
// internal/query's own doc comment warns against for column names.
//
// # Reorg-invalidated windows render as absent, not as zero
//
// views.InvalidateOverlapping (internal/views/recompute.go, Task 11)
// deletes view_output rows whose windows overlap a reorged block range, in
// the same transaction as the reorg itself, and nothing yet recomputes what
// was deleted — Task 11's own report says so explicitly: invalidation is
// wired in, a refresh job is not. So at any moment some windows a caller
// might expect, sitting between two windows that both exist, may simply not
// be in view_output.
//
// This handler's ruling: a missing window is omitted from the response, not
// backfilled. The query below is a plain SELECT of whatever rows actually
// exist in view_output — there is no code here that first generates the
// calendar of windows a view "should" have and then fills the gaps in it.
// An invalidated-and-not-yet-recomputed window is therefore simply absent
// from the JSON array, the same way it is simply absent from the table.
// Synthesizing a zero for it, repeating the previous window's value, or
// interpolating across the gap would each turn "we discarded this because
// the chain rewrote history and have not recomputed it yet" into a
// fabricated number indistinguishable from a genuinely computed one — which
// is a worse answer than an honestly incomplete series. A caller that needs
// to know *which* windows are missing, not just that some might be, can
// compare consecutive window_end values against the view's bucket width;
// this endpoint does not compute that for them, for the same reason it does
// not fill the gap itself.
func (s *Server) ListViewOutput(w http.ResponseWriter, r *http.Request) {
	name := chi.URLParam(r, "name")
	if !validText(name) {
		s.writeError(w, http.StatusBadRequest, invalidViewName, nil)
		return
	}

	versionStr := r.URL.Query().Get("version")
	if versionStr == "" {
		s.writeError(w, http.StatusBadRequest,
			"the \"version\" query parameter is required: view_output is keyed by "+
				"(view_name, version) and there is no implicit \"current\" version to assume", nil)
		return
	}
	version, err := strconv.ParseInt(versionStr, 10, 32) // version is an INT
	if err != nil || version <= 0 {
		s.writeError(w, http.StatusBadRequest,
			fmt.Sprintf("version must be a positive integer, got %q", versionStr), nil)
		return
	}

	rows, err := s.DB.QueryContext(r.Context(), `
		SELECT window_start, window_end, value::text, computed_at, worker_id
		FROM view_output
		WHERE view_name = $1 AND version = $2
		ORDER BY window_end
	`, name, version)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "", err)
		return
	}
	defer rows.Close()
	s.writeRows(w, rows)
}

// promoteRequest is POST /views/{name}/promote's body. version is required
// because materialized_views is keyed (view_name, version) and a name
// alone does not identify a row — see this function's doc comment.
type promoteRequest struct {
	Version    int `json:"version"`
	RolloutPct int `json:"rollout_pct"`
}

// rollbackRequest is POST /views/{name}/rollback's body. Reason is
// required — see RollbackView's doc comment.
type rollbackRequest struct {
	Version int    `json:"version"`
	Reason  string `json:"reason"`
}

// PromoteView advances one registered view version's rollout percentage.
//
// # version lives in the body, not the path
//
// materialized_views' primary key is (view_name, version); a route of only
// /views/{name}/promote names half of it. The choice made here is that
// {name} in the path identifies *which view*, the way a REST path
// typically names the resource being acted on, while everything specific
// to *this particular promotion request* — which version, to what
// percentage — travels in the JSON body alongside each other, since
// promote and rollback are actions (POST), not idempotent updates to a
// path-addressed resource. Both PromoteView and RollbackView follow this
// split identically: {name} in the path, version in the body.
//
// # Why this calls internal/control and never internal/views directly
//
// internal/views owns materialized_views' storage but deliberately not the
// rollout *legality* — internal/control's doc comment explains the split at
// length. Calling views.Promote here would write whatever percentage the
// request asked for without ever checking whether the move is legal: a
// rolled-back version could be revived, or rollout could be dialed
// backward. control.Promote is control's own applier: it reads the current
// state, asks control.Transition whether reaching the requested percentage
// from there is allowed, and only then writes, guarded by a
// compare-and-swap against a concurrent writer (views.CASStatus).
//
// An illegal transition (control.ErrIllegalTransition) or a lost race
// against a concurrent writer (control.ErrLostRace) is reported as 409
// Conflict with control's own message, which is safe to show — it names
// only the view, version and status involved, never SQL. An unregistered
// (view_name, version) is a 404. Anything else is a genuine failure, logged
// server-side and hidden behind a generic 500 — see respondControlError.
func (s *Server) PromoteView(w http.ResponseWriter, r *http.Request) {
	name := chi.URLParam(r, "name")

	if !validText(name) {
		s.writeError(w, http.StatusBadRequest, invalidViewName, nil)
		return
	}

	var req promoteRequest
	if !s.decodeJSONBody(w, r, maxControlBodyBytes, &req) {
		return
	}
	if req.Version <= 0 || req.Version > math.MaxInt32 {
		s.writeError(w, http.StatusBadRequest, "version must be a positive 32-bit integer", nil)
		return
	}
	if req.RolloutPct < 0 || req.RolloutPct > 100 {
		s.writeError(w, http.StatusBadRequest, "rollout_pct must be between 0 and 100", nil)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), controlRequestTimeout)
	defer cancel()

	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "", err)
		return
	}
	defer tx.Rollback() //nolint:errcheck // no-op once committed below

	if err := control.Promote(ctx, tx, name, req.Version, req.RolloutPct); err != nil {
		s.respondControlError(w, err)
		return
	}
	if err := tx.Commit(); err != nil {
		s.writeError(w, http.StatusInternalServerError, "", err)
		return
	}

	// Recorded only now the transaction has committed -- a promote whose
	// commit fails above returns before reaching this line, so the gauge
	// can never claim a percentage the database does not actually hold.
	// See RollbackView's matching DeleteLabelValues for the other half of
	// this series' lifecycle.
	if s.Metrics != nil {
		s.Metrics.ViewRolloutPct.WithLabelValues(name, strconv.Itoa(req.Version)).Set(float64(req.RolloutPct))
	}

	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"view_name":   name,
		"version":     req.Version,
		"status":      string(views.StatusForPct(req.RolloutPct)),
		"rollout_pct": req.RolloutPct,
	})
}

// RollbackView retires one registered view version, through
// internal/control — see PromoteView's doc comment for why this package
// never calls internal/views directly.
//
// reason is required, not merely accepted: materialized_views.rollback_reason
// is this project's audit trail for *why* a version was pulled (see that
// column's comment in migrations/004_views.up.sql and internal/control's
// Rollback), and a rollback recorded with no reason is exactly the defect
// this project's own history already fixed once further down the stack
// (internal/views.Rollback, then the brief for this package's Rollback).
// Refusing an empty reason here, before a transaction is even opened, keeps
// that fix from being undone at the one layer that actually receives
// caller input.
func (s *Server) RollbackView(w http.ResponseWriter, r *http.Request) {
	name := chi.URLParam(r, "name")

	if !validText(name) {
		s.writeError(w, http.StatusBadRequest, invalidViewName, nil)
		return
	}

	var req rollbackRequest
	if !s.decodeJSONBody(w, r, maxControlBodyBytes, &req) {
		return
	}
	if req.Version <= 0 || req.Version > math.MaxInt32 {
		s.writeError(w, http.StatusBadRequest, "version must be a positive 32-bit integer", nil)
		return
	}
	if req.Reason == "" {
		s.writeError(w, http.StatusBadRequest,
			"reason is required: materialized_views.rollback_reason is this project's "+
				"audit trail for why a version was pulled, and an empty reason defeats it", nil)
		return
	}

	if !validText(req.Reason) {
		s.writeError(w, http.StatusBadRequest, "reason must not contain NUL bytes", nil)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), controlRequestTimeout)
	defer cancel()

	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "", err)
		return
	}
	defer tx.Rollback() //nolint:errcheck // no-op once committed below

	if err := control.Rollback(ctx, tx, name, req.Version, req.Reason); err != nil {
		s.respondControlError(w, err)
		return
	}
	if err := tx.Commit(); err != nil {
		s.writeError(w, http.StatusInternalServerError, "", err)
		return
	}

	// Removed, not zeroed, and only now the transaction has committed -- see
	// ViewRolloutPct's doc comment in internal/metrics for why absence
	// rather than a zero value is what a rolled-back version must report.
	// A rollback whose commit fails above returns before reaching this
	// line, so the series survives exactly as long as the row it describes
	// claims to still be active.
	if s.Metrics != nil {
		s.Metrics.ViewRolloutPct.DeleteLabelValues(name, strconv.Itoa(req.Version))
	}

	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"view_name": name,
		"version":   req.Version,
		"status":    string(views.StatusRolledBack),
		"reason":    req.Reason,
	})
}

// respondControlError classifies an error from control.Promote or
// control.Rollback and writes the matching response.
//
//   - control.ErrIllegalTransition (which also covers Promote's own
//     "percentage must increase" and "percentage in range" refusals — see
//     internal/control/control_plane.go) and control.ErrLostRace (a
//     concurrent writer changed the row between this call's read and its
//     compare-and-swap write) are both 409 Conflict: the request was
//     well-formed, but the state it wanted to reach conflicts with the
//     state the row is actually in. Both errors' own text is safe to show —
//     see control's doc comment — so it is returned verbatim.
//   - views.ErrViewVersionNotFound is 404: the (view_name, version) named
//     in the request was never registered.
//   - Anything else is a genuine failure (a dropped connection, a
//     constraint violation control did not anticipate) and becomes a
//     generic 500, logged server-side — see writeError.
func (s *Server) respondControlError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, control.ErrIllegalTransition), errors.Is(err, control.ErrLostRace):
		s.writeError(w, http.StatusConflict, err.Error(), nil)
	case errors.Is(err, views.ErrViewVersionNotFound):
		s.writeError(w, http.StatusNotFound, err.Error(), nil)
	default:
		s.writeError(w, http.StatusInternalServerError, "", err)
	}
}
