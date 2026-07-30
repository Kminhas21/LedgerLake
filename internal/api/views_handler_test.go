package api

import (
	"context"
	"database/sql"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestListViews_ReturnsFullRolloutHistory proves ListViews returns every
// registered version, not only whichever is currently live.
func TestListViews_ReturnsFullRolloutHistory(t *testing.T) {
	s := openTestServer(t)
	registerView(t, s.DB, "price", 1, "rolled_back", 10)
	registerView(t, s.DB, "price", 2, "live", 100)

	rec := doRequest(s, http.MethodGet, "/views", nil)
	require.Equal(t, http.StatusOK, rec.Code)

	var rows []map[string]interface{}
	decodeBody(t, rec, &rows)
	require.Len(t, rows, 2)
	assert.EqualValues(t, 1, rows[0]["version"])
	assert.Equal(t, "rolled_back", rows[0]["status"])
	assert.EqualValues(t, 2, rows[1]["version"])
	assert.Equal(t, "live", rows[1]["status"])
}

// --- promote ---------------------------------------------------------------

// TestPromoteView_LegalTransitionSucceeds is the happy path: a fresh
// canary (10%) promoted to 50% must land at 'promoting' and persist.
func TestPromoteView_LegalTransitionSucceeds(t *testing.T) {
	s := openTestServer(t)
	registerView(t, s.DB, "price", 1, "canary", 10)

	rec := doRequest(s, http.MethodPost, "/views/price/promote",
		jsonBody(t, promoteRequest{Version: 1, RolloutPct: 50}))

	require.Equal(t, http.StatusOK, rec.Code)
	var body map[string]interface{}
	decodeBody(t, rec, &body)
	assert.Equal(t, "promoting", body["status"])
	assert.EqualValues(t, 50, body["rollout_pct"])

	status, pct := readViewState(t, s.DB, "price", 1)
	assert.Equal(t, "promoting", status)
	assert.Equal(t, 50, pct)
}

// TestPromoteView_IllegalTransitionReturns409AndLeavesStateUnchanged is the
// direct test named in this task's brief: promoting an already-rolled-back
// version must be a 409, and — the part a shallow test would miss — the
// row must be provably untouched afterwards, not silently written and then
// reported as an error.
func TestPromoteView_IllegalTransitionReturns409AndLeavesStateUnchanged(t *testing.T) {
	s := openTestServer(t)
	registerView(t, s.DB, "price", 1, "rolled_back", 10)

	rec := doRequest(s, http.MethodPost, "/views/price/promote",
		jsonBody(t, promoteRequest{Version: 1, RolloutPct: 50}))

	require.Equal(t, http.StatusConflict, rec.Code)
	var body errorBody
	decodeBody(t, rec, &body)
	assert.Contains(t, body.Error, "rolled_back")

	status, pct := readViewState(t, s.DB, "price", 1)
	assert.Equal(t, "rolled_back", status, "an illegal promote must never change status")
	assert.Equal(t, 10, pct, "an illegal promote must never change rollout_pct")
}

// TestPromoteView_NonIncreasingPercentageReturns409 exercises the other
// illegal-transition path control.Promote enforces itself (percentage
// must strictly increase) — this is the case Task 13's control_plane.go
// edit specifically wrapped in ErrIllegalTransition so it would land here
// as a 409 instead of falling through to a 500.
func TestPromoteView_NonIncreasingPercentageReturns409(t *testing.T) {
	s := openTestServer(t)
	registerView(t, s.DB, "price", 1, "canary", 10)

	rec := doRequest(s, http.MethodPost, "/views/price/promote",
		jsonBody(t, promoteRequest{Version: 1, RolloutPct: 10}))

	require.Equal(t, http.StatusConflict, rec.Code)
	status, pct := readViewState(t, s.DB, "price", 1)
	assert.Equal(t, "canary", status)
	assert.Equal(t, 10, pct)
}

// TestPromoteView_UnregisteredVersionReturns404 covers the "no such row"
// case, distinct from an illegal transition on a row that does exist.
func TestPromoteView_UnregisteredVersionReturns404(t *testing.T) {
	s := openTestServer(t)
	rec := doRequest(s, http.MethodPost, "/views/no_such_view/promote",
		jsonBody(t, promoteRequest{Version: 1, RolloutPct: 50}))
	assert.Equal(t, http.StatusNotFound, rec.Code)
}

// TestPromoteView_OutOfRangePercentageReturns400 proves the handler's own
// pre-validation catches an out-of-band percentage before it ever reaches
// control.Promote, as a 400 (a malformed request) rather than a 409 (a
// well-formed request the state machine refuses).
func TestPromoteView_OutOfRangePercentageReturns400(t *testing.T) {
	s := openTestServer(t)
	registerView(t, s.DB, "price", 1, "canary", 10)

	rec := doRequest(s, http.MethodPost, "/views/price/promote",
		jsonBody(t, promoteRequest{Version: 1, RolloutPct: 150}))

	assert.Equal(t, http.StatusBadRequest, rec.Code)
}

// TestPromoteView_MissingVersionReturns400 proves version is actually
// required, not merely accepted and defaulted to zero.
func TestPromoteView_MissingVersionReturns400(t *testing.T) {
	s := openTestServer(t)
	registerView(t, s.DB, "price", 1, "canary", 10)

	rec := doRequest(s, http.MethodPost, "/views/price/promote",
		jsonBody(t, promoteRequest{RolloutPct: 50}))

	assert.Equal(t, http.StatusBadRequest, rec.Code)
}

// --- rollback ----------------------------------------------------------

// TestRollbackView_RecordsReason is the direct test named in this task's
// brief: a rollback must persist its reason to rollback_reason, read back
// with a plain query rather than through any function that could paper
// over it being left NULL.
func TestRollbackView_RecordsReason(t *testing.T) {
	s := openTestServer(t)
	registerView(t, s.DB, "price", 1, "canary", 10)

	const reason = "price computation returned negative values in production"
	rec := doRequest(s, http.MethodPost, "/views/price/rollback",
		jsonBody(t, rollbackRequest{Version: 1, Reason: reason}))

	require.Equal(t, http.StatusOK, rec.Code)
	var body map[string]interface{}
	decodeBody(t, rec, &body)
	assert.Equal(t, "rolled_back", body["status"])
	assert.Equal(t, reason, body["reason"])

	status, _ := readViewState(t, s.DB, "price", 1)
	assert.Equal(t, "rolled_back", status)

	var gotReason sql.NullString
	require.NoError(t, s.DB.QueryRow(
		"SELECT rollback_reason FROM materialized_views WHERE view_name = $1 AND version = $2",
		"price", 1).Scan(&gotReason))
	require.True(t, gotReason.Valid, "rollback_reason must be recorded, not left NULL")
	assert.Equal(t, reason, gotReason.String)
}

// TestRollbackView_EmptyReasonReturns400 proves an empty reason is refused
// before a transaction is even opened, rather than silently accepted as
// "no reason given."
func TestRollbackView_EmptyReasonReturns400(t *testing.T) {
	s := openTestServer(t)
	registerView(t, s.DB, "price", 1, "canary", 10)

	rec := doRequest(s, http.MethodPost, "/views/price/rollback",
		jsonBody(t, rollbackRequest{Version: 1, Reason: ""}))

	require.Equal(t, http.StatusBadRequest, rec.Code)

	status, _ := readViewState(t, s.DB, "price", 1)
	assert.Equal(t, "canary", status, "a refused rollback must not change status")
}

// TestRollbackView_IsTerminal proves the specific policy this task's
// defect list calls out by name: rolled_back -> rolled_back is illegal
// (409), and a second rollback does not overwrite the first reason.
func TestRollbackView_IsTerminal(t *testing.T) {
	s := openTestServer(t)
	registerView(t, s.DB, "price", 1, "canary", 10)

	rec := doRequest(s, http.MethodPost, "/views/price/rollback",
		jsonBody(t, rollbackRequest{Version: 1, Reason: "first rollback"}))
	require.Equal(t, http.StatusOK, rec.Code)

	rec = doRequest(s, http.MethodPost, "/views/price/rollback",
		jsonBody(t, rollbackRequest{Version: 1, Reason: "second rollback"}))
	require.Equal(t, http.StatusConflict, rec.Code)

	var gotReason sql.NullString
	require.NoError(t, s.DB.QueryRow(
		"SELECT rollback_reason FROM materialized_views WHERE view_name = $1 AND version = $2",
		"price", 1).Scan(&gotReason))
	assert.Equal(t, "first rollback", gotReason.String,
		"the refused second rollback must not have overwritten the first reason")
}

// TestRollbackView_FromCanaryDirectlySucceeds proves a canary can roll
// back without ever having been promoted — the state-graph rule this
// task's defect list specifically requires this endpoint to respect.
func TestRollbackView_FromCanaryDirectlySucceeds(t *testing.T) {
	s := openTestServer(t)
	registerView(t, s.DB, "price", 1, "canary", 10)

	rec := doRequest(s, http.MethodPost, "/views/price/rollback",
		jsonBody(t, rollbackRequest{Version: 1, Reason: "bad definition, pulling before promotion"}))

	require.Equal(t, http.StatusOK, rec.Code)
	status, _ := readViewState(t, s.DB, "price", 1)
	assert.Equal(t, "rolled_back", status)
}

// --- view output -------------------------------------------------------

// TestListViewOutput_MissingVersionParamReturns400 proves version is
// required, matching the same rule promote/rollback enforce for the same
// reason (view_output is keyed by (view_name, version), no implicit
// "current" version exists).
func TestListViewOutput_MissingVersionParamReturns400(t *testing.T) {
	s := openTestServer(t)
	rec := doRequest(s, http.MethodGet, "/views/price/output", nil)
	assert.Equal(t, http.StatusBadRequest, rec.Code)
}

// TestListViewOutput_ReorgInvalidatedWindowIsAbsentNotZero is the direct
// test for this task's ruling on rendering an invalidated view window: it
// seeds two windows and leaves a gap between them where a third window
// would be (simulating views.InvalidateOverlapping having deleted it, per
// internal/views/recompute.go from Task 11), and proves the response
// contains exactly the two surviving windows — no synthesized zero, no
// repeated prior value, nothing at all standing in for the missing one.
func TestListViewOutput_ReorgInvalidatedWindowIsAbsentNotZero(t *testing.T) {
	s := openTestServer(t)
	registerView(t, s.DB, "price", 1, "live", 100)

	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	insertViewOutput(t, s.DB, "price", 1, base, base.Add(time.Minute), "100")
	// The window for [base+1m, base+2m] would go here; it was invalidated
	// by a reorg and nothing has recomputed it, so no row exists for it.
	insertViewOutput(t, s.DB, "price", 1, base.Add(2*time.Minute), base.Add(3*time.Minute), "300")

	rec := doRequest(s, http.MethodGet, "/views/price/output?version=1", nil)
	require.Equal(t, http.StatusOK, rec.Code)

	var rows []map[string]interface{}
	decodeBody(t, rec, &rows)
	require.Len(t, rows, 2, "the invalidated window must be absent, not present with a fabricated value")

	for _, row := range rows {
		v, ok := row["value"].(string)
		require.True(t, ok, "value is rendered as text, matching internal/query's NUMERIC-as-text convention")
		assert.NotEqual(t, "0", v, "a real window's value must never be confused with a zero-filled gap")
	}

	// Explicitly: the response body must not contain a window_end for the
	// missing minute anywhere, in any form -- there is no gap-filling code
	// path here to regress, but this pins the observable contract even if
	// one is added later without updating this test.
	assert.NotContains(t, rec.Body.String(), base.Add(time.Minute).Format(time.RFC3339))
}

// readViewState reads back one view version's status and rollout_pct with
// a plain query, independent of any handler under test — so a test can
// prove a refused write really changed nothing, not merely that the
// handler returned an error.
func readViewState(t *testing.T, db *sql.DB, viewName string, version int) (status string, pct int) {
	t.Helper()
	require.NoError(t, db.QueryRowContext(context.Background(), `
		SELECT status, rollout_pct FROM materialized_views
		WHERE view_name = $1 AND version = $2
	`, viewName, version).Scan(&status, &pct))
	return status, pct
}
