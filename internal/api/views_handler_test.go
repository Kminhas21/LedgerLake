package api

import (
	"context"
	"database/sql"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"miniedge/blockchain/internal/metrics"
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

// --- register --------------------------------------------------------------

// TestRegisterView_MintsVersionOneAtCanary is the entry point to the whole
// control plane: without it nothing in either binary could put a row in
// materialized_views, so /views/{name}/promote and .../rollback had no
// reachable starting state and the README's control-plane walkthrough was
// not reproducible by anyone following it.
func TestRegisterView_MintsVersionOneAtCanary(t *testing.T) {
	s := openTestServer(t)

	rec := doRequest(s, http.MethodPost, "/views",
		jsonBody(t, map[string]interface{}{
			"view_name": "ohlc_1m",
			"kind":      "ohlc",
			"params":    map[string]interface{}{"bucket": "1m"},
		}))
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())

	var got map[string]interface{}
	decodeBody(t, rec, &got)
	assert.Equal(t, "ohlc_1m", got["view_name"])
	assert.EqualValues(t, 1, got["version"])
	assert.Equal(t, "canary", got["status"])
	assert.EqualValues(t, 10, got["rollout_pct"])

	var status string
	var pct int
	require.NoError(t, s.DB.QueryRowContext(context.Background(),
		`SELECT status, rollout_pct FROM materialized_views WHERE view_name = 'ohlc_1m' AND version = 1`).
		Scan(&status, &pct))
	assert.Equal(t, "canary", status)
	assert.Equal(t, 10, pct)
}

// TestRegisterView_SecondRegistrationMintsANewVersion proves re-registering
// a view name does not overwrite the version already rolled out — the whole
// point of the registry is that every definition ever tried keeps its own
// row (see internal/views' Register doc comment), which is also the
// documented recovery path from a rolled_back version.
func TestRegisterView_SecondRegistrationMintsANewVersion(t *testing.T) {
	s := openTestServer(t)
	body := map[string]interface{}{"view_name": "price", "kind": "price"}

	first := doRequest(s, http.MethodPost, "/views", jsonBody(t, body))
	require.Equal(t, http.StatusCreated, first.Code, first.Body.String())
	second := doRequest(s, http.MethodPost, "/views", jsonBody(t, body))
	require.Equal(t, http.StatusCreated, second.Code, second.Body.String())

	var got map[string]interface{}
	decodeBody(t, second, &got)
	assert.EqualValues(t, 2, got["version"])

	var n int
	require.NoError(t, s.DB.QueryRowContext(context.Background(),
		`SELECT count(*) FROM materialized_views WHERE view_name = 'price'`).Scan(&n))
	assert.Equal(t, 2, n)
}

// TestRegisterView_RegisterThenPromoteThenRollback walks the exact sequence
// the README documents, start to finish, through HTTP only — the property
// that was missing before this endpoint existed.
func TestRegisterView_RegisterThenPromoteThenRollback(t *testing.T) {
	s := openTestServer(t)

	created := doRequest(s, http.MethodPost, "/views",
		jsonBody(t, map[string]interface{}{"view_name": "ohlc_1m", "kind": "ohlc"}))
	require.Equal(t, http.StatusCreated, created.Code, created.Body.String())

	promoted := doRequest(s, http.MethodPost, "/views/ohlc_1m/promote",
		jsonBody(t, promoteRequest{Version: 1, RolloutPct: 50}))
	require.Equal(t, http.StatusOK, promoted.Code, promoted.Body.String())

	rolledBack := doRequest(s, http.MethodPost, "/views/ohlc_1m/rollback",
		jsonBody(t, rollbackRequest{Version: 1, Reason: "p99 regression on the 1m bucket"}))
	require.Equal(t, http.StatusOK, rolledBack.Code, rolledBack.Body.String())

	// And rolled_back is terminal, which only means anything once the row
	// it applies to could actually be created through this API.
	revived := doRequest(s, http.MethodPost, "/views/ohlc_1m/promote",
		jsonBody(t, promoteRequest{Version: 1, RolloutPct: 100}))
	assert.Equal(t, http.StatusConflict, revived.Code)
}

// TestRegisterView_RejectsBadInput covers every 400 this handler owns. A
// kind nothing in internal/views can compute is refused here rather than
// stored: materialized_views is a registry of definitions this system can
// actually evaluate, and a row naming a kind no code implements is a
// registration that looks successful and can never produce output.
func TestRegisterView_RejectsBadInput(t *testing.T) {
	s := openTestServer(t)

	cases := []struct {
		name string
		body string
		want string
	}{
		{"empty view_name", `{"view_name":"","kind":"price"}`, "view_name"},
		{"missing view_name", `{"kind":"price"}`, "view_name"},
		{"unknown kind", `{"view_name":"x","kind":"teleport"}`, "kind"},
		{"missing kind", `{"view_name":"x"}`, "kind"},
		{"malformed JSON", `{"view_name":`, "malformed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := doRequest(s, http.MethodPost, "/views", strings.NewReader(tc.body))
			require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())

			var body errorBody
			decodeBody(t, rec, &body)
			assert.Contains(t, body.Error, tc.want)

			var n int
			require.NoError(t, s.DB.QueryRowContext(context.Background(),
				`SELECT count(*) FROM materialized_views`).Scan(&n))
			assert.Zero(t, n, "a refused registration must not write a row")
		})
	}
}

// TestRegisterView_OversizedBodyReturns413 pins that this endpoint gets the
// same unauthenticated-server body cap every other POST here does.
func TestRegisterView_OversizedBodyReturns413(t *testing.T) {
	s := openTestServer(t)
	huge := `{"view_name":"x","kind":"price","params":{"pad":"` +
		strings.Repeat("a", maxControlBodyBytes) + `"}}`

	rec := doRequest(s, http.MethodPost, "/views", strings.NewReader(huge))
	assert.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)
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

// TestPromoteView_SetsRolloutGauge proves the actual wiring this task adds:
// a promote that lands (committed, 200 OK) sets ViewRolloutPct to the
// requested percentage, keyed by (view_name, version) -- not merely that
// calling GaugeVec.Set works in isolation (internal/metrics/metrics_test.go
// already covers that primitive directly).
//
// The isolated registry here is what makes this a meaningful assertion: if
// PromoteView wrote into api.DefaultMetrics instead of s.Metrics, or into
// nothing at all, this test's own registry would simply never see the
// series, and GatherAndCompare would fail loudly rather than silently
// passing against leftover state from another test.
func TestPromoteView_SetsRolloutGauge(t *testing.T) {
	s := openTestServer(t)
	registerView(t, s.DB, "price", 1, "canary", 10)
	reg := prometheus.NewRegistry()
	s.SetMetrics(metrics.NewAPIMetrics(reg))

	rec := doRequest(s, http.MethodPost, "/views/price/promote",
		jsonBody(t, promoteRequest{Version: 1, RolloutPct: 50}))
	require.Equal(t, http.StatusOK, rec.Code)

	want := `
		# HELP ledgerlake_view_rollout_pct Current rollout percentage of one materialized view version. Absent once the version is rolled_back.
		# TYPE ledgerlake_view_rollout_pct gauge
		ledgerlake_view_rollout_pct{version="1",view_name="price"} 50
	`
	assert.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(want), "ledgerlake_view_rollout_pct"))
}

// TestPromoteView_FailedTransitionDoesNotSetGauge proves the gauge is
// written only after control.Promote's compare-and-swap actually lands --
// an illegal transition (here: promoting a rolled_back version, already
// proven a 409 by TestPromoteView_IllegalTransitionReturns409AndLeavesStateUnchanged)
// must leave no series behind, matching the row it describes staying
// unchanged in the database.
func TestPromoteView_FailedTransitionDoesNotSetGauge(t *testing.T) {
	s := openTestServer(t)
	registerView(t, s.DB, "price", 1, "rolled_back", 10)
	reg := prometheus.NewRegistry()
	s.SetMetrics(metrics.NewAPIMetrics(reg))

	rec := doRequest(s, http.MethodPost, "/views/price/promote",
		jsonBody(t, promoteRequest{Version: 1, RolloutPct: 50}))
	require.Equal(t, http.StatusConflict, rec.Code)

	assert.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(""), "ledgerlake_view_rollout_pct"),
		"a promote that never committed must not have set anything")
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

// TestRollbackView_RemovesRolloutGaugeSeries is the direct test for
// ViewRolloutPct's documented "removed, not zeroed" contract: a version
// that was promoted and then rolled back must leave *no* series in
// ledgerlake_view_rollout_pct for it -- absence, not a value of 0, which
// this task's brief calls out explicitly as indistinguishable from "just
// registered, never promoted" and therefore not an acceptable substitute.
//
// This would still pass if RollbackView simply never touched the gauge at
// all (nothing was ever set, so nothing needs removing) -- the promote
// beforehand is what rules that out: the gauge demonstrably exists first,
// then demonstrably does not after the rollback that follows it.
func TestRollbackView_RemovesRolloutGaugeSeries(t *testing.T) {
	s := openTestServer(t)
	registerView(t, s.DB, "price", 1, "canary", 10)
	reg := prometheus.NewRegistry()
	s.SetMetrics(metrics.NewAPIMetrics(reg))

	rec := doRequest(s, http.MethodPost, "/views/price/promote",
		jsonBody(t, promoteRequest{Version: 1, RolloutPct: 50}))
	require.Equal(t, http.StatusOK, rec.Code)
	require.NoError(t, testutil.GatherAndCompare(reg,
		strings.NewReader(`
			# HELP ledgerlake_view_rollout_pct Current rollout percentage of one materialized view version. Absent once the version is rolled_back.
			# TYPE ledgerlake_view_rollout_pct gauge
			ledgerlake_view_rollout_pct{version="1",view_name="price"} 50
		`), "ledgerlake_view_rollout_pct"),
		"the series must exist after the promote, or this test cannot prove removal")

	rec = doRequest(s, http.MethodPost, "/views/price/rollback",
		jsonBody(t, rollbackRequest{Version: 1, Reason: "price computation returned negative values"}))
	require.Equal(t, http.StatusOK, rec.Code)

	assert.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(""), "ledgerlake_view_rollout_pct"),
		"a rolled-back version must report no rollout percentage at all, not 0")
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
