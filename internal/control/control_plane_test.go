package control

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"miniedge/blockchain/internal/testdb"
	"miniedge/blockchain/internal/views"
)

// openTestControl opens TEST_DATABASE_URL, skipping cleanly if unset,
// takes the cross-package advisory lock (internal/testdb), and truncates
// materialized_views -- the only table this package's tests touch.
//
// It is the only place in this package that opens the database, mirroring
// internal/views' openTestViews and internal/store's openTestStore: `go
// test ./...` runs every package's tests as a separate process against one
// shared database, and without the shared lock those processes would
// truncate materialized_views out from under each other (views' own
// tests truncate it too).
func openTestControl(t *testing.T) *sql.DB {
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

	_, err = db.ExecContext(context.Background(), "TRUNCATE materialized_views RESTART IDENTITY")
	require.NoError(t, err)
	return db
}

// withTx runs fn inside a transaction and commits it, failing the test on
// any error.
func withTx(t *testing.T, db *sql.DB, fn func(tx *sql.Tx) error) {
	t.Helper()
	tx, err := db.BeginTx(context.Background(), nil)
	require.NoError(t, err)
	defer tx.Rollback() //nolint:errcheck // no-op once committed below
	require.NoError(t, fn(tx))
	require.NoError(t, tx.Commit())
}

// withTxErr runs fn inside a transaction and returns fn's error without
// failing the test, for tests asserting Promote/Rollback themselves return
// an error. It always rolls back: none of those callers has anything to
// commit when they return an error.
func withTxErr(db *sql.DB, fn func(tx *sql.Tx) error) error {
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	return fn(tx)
}

// registerView registers a fresh view definition under a test-chosen name
// and returns its (always 1, for a fresh name) version.
func registerView(t *testing.T, db *sql.DB, name string) int {
	t.Helper()
	var version int
	withTx(t, db, func(tx *sql.Tx) error {
		var err error
		version, err = views.Register(context.Background(), tx, views.Definition{ViewName: name, Kind: "price"})
		return err
	})
	return version
}

// currentState reads back status and rollout_pct directly, for tests that
// need to confirm what actually landed in the database rather than trust
// a function's own return value.
func currentState(t *testing.T, db *sql.DB, name string, version int) (views.Status, int) {
	t.Helper()
	tx, err := db.BeginTx(context.Background(), nil)
	require.NoError(t, err)
	defer tx.Rollback() //nolint:errcheck
	status, pct, err := views.CurrentStatus(context.Background(), tx, name, version)
	require.NoError(t, err)
	return status, pct
}

// rollbackReason reads materialized_views.rollback_reason directly.
func rollbackReason(t *testing.T, db *sql.DB, name string, version int) sql.NullString {
	t.Helper()
	var reason sql.NullString
	require.NoError(t, db.QueryRowContext(context.Background(),
		"SELECT rollback_reason FROM materialized_views WHERE view_name = $1 AND version = $2",
		name, version).Scan(&reason))
	return reason
}

// ---------------------------------------------------------------------
// Transition: the pure function. No database needed for any of these.
// ---------------------------------------------------------------------

// TestTransition_FullCrossProduct drives every (from, to) pair across the
// four states -- 16 cases, the entire domain -- and asserts each one
// matches legalEdges exactly: legal transitions return nil, illegal ones
// return an error naming both the from and to status. This is the
// exhaustive table defect 6 (and defect 3's "decide and enforce, not
// leave it to fall out of one if") asks for.
//
// pctFor always supplies a percentage consistent with `to`'s own band, so
// this test isolates the (from, to) graph-legality dimension from
// band-consistency, which gets its own dedicated tests below -- a case
// that failed here because of a mismatched percentage, rather than a
// genuinely illegal edge, would be the wrong test catching the wrong bug.
func TestTransition_FullCrossProduct(t *testing.T) {
	allStatuses := []views.Status{
		views.StatusCanary, views.StatusPromoting, views.StatusLive, views.StatusRolledBack,
	}
	pctFor := func(s views.Status) int {
		switch s {
		case views.StatusCanary:
			return 5
		case views.StatusPromoting:
			return 50
		case views.StatusLive:
			return 100
		default: // rolled_back: band-irrelevant, Transition ignores pct for this target
			return 0
		}
	}

	// The full legal-edge set, restated independently of legalEdges'
	// literal so this test would still catch a mistake in that literal --
	// if it just re-imported legalEdges itself, a bug there would be
	// invisible to this test by construction.
	type pair struct{ from, to views.Status }
	legal := map[pair]bool{
		{views.StatusCanary, views.StatusCanary}:        true,
		{views.StatusCanary, views.StatusPromoting}:     true,
		{views.StatusCanary, views.StatusLive}:          true,
		{views.StatusCanary, views.StatusRolledBack}:    true,
		{views.StatusPromoting, views.StatusPromoting}:  true,
		{views.StatusPromoting, views.StatusLive}:       true,
		{views.StatusPromoting, views.StatusRolledBack}: true,
		{views.StatusLive, views.StatusLive}:            true,
		{views.StatusLive, views.StatusRolledBack}:      true,
	}

	for _, from := range allStatuses {
		for _, to := range allStatuses {
			wantLegal := legal[pair{from, to}]
			err := Transition(from, to, pctFor(to))
			if wantLegal {
				assert.NoErrorf(t, err, "%s -> %s must be legal", from, to)
			} else {
				require.Errorf(t, err, "%s -> %s must be illegal", from, to)
				assert.ErrorIsf(t, err, ErrIllegalTransition, "%s -> %s", from, to)
				assert.Containsf(t, err.Error(), string(from), "%s -> %s: error must name the source status", from, to)
				assert.Containsf(t, err.Error(), string(to), "%s -> %s: error must name the target status", from, to)
			}
		}
	}
}

// TestTransition_RolledBackNeverLoops is the direct test for defect 3's
// explicit "is rolled_back -> rolled_back legal?" question, isolated from
// the full cross product above so a regression here fails with an
// unambiguous name.
func TestTransition_RolledBackNeverLoops(t *testing.T) {
	err := Transition(views.StatusRolledBack, views.StatusRolledBack, 0)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrIllegalTransition)
}

// TestTransition_CanaryCanRollBackWithoutPromotion is the direct test for
// defect 3's "can canary roll back directly" question.
func TestTransition_CanaryCanRollBackWithoutPromotion(t *testing.T) {
	assert.NoError(t, Transition(views.StatusCanary, views.StatusRolledBack, 10))
}

// TestTransition_RejectsPercentageOutsideTargetBand proves the second half
// of Transition's contract: even a graph-legal (from, to) pair is refused
// if pct does not actually belong to to's band. Without this check,
// Transition(canary, canary, 50) would say "legal" while lying about what
// 50% means.
func TestTransition_RejectsPercentageOutsideTargetBand(t *testing.T) {
	cases := []struct {
		name string
		from views.Status
		to   views.Status
		pct  int
	}{
		{"pct in promoting band claimed as canary", views.StatusCanary, views.StatusCanary, 50},
		{"pct in canary band claimed as promoting", views.StatusCanary, views.StatusPromoting, 5},
		{"pct in promoting band claimed as live", views.StatusPromoting, views.StatusLive, 50},
		{"pct in live band claimed as promoting", views.StatusPromoting, views.StatusPromoting, 100},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := Transition(tc.from, tc.to, tc.pct)
			require.Error(t, err)
			assert.ErrorIs(t, err, ErrIllegalTransition)
		})
	}
}

// TestTransition_BandBoundaries pins the exact edges (10 stays canary, 11
// is the first promoting value, 100 is the only live value), mirroring
// views.TestPromote_StatusBands so control's reuse of StatusForPct is
// pinned from this side too.
func TestTransition_BandBoundaries(t *testing.T) {
	cases := []struct {
		pct   int
		to    views.Status
		legal bool
	}{
		{10, views.StatusCanary, true},
		{11, views.StatusCanary, false},
		{11, views.StatusPromoting, true},
		{99, views.StatusPromoting, true},
		{100, views.StatusPromoting, false},
		{100, views.StatusLive, true},
	}
	for _, tc := range cases {
		err := Transition(views.StatusCanary, tc.to, tc.pct)
		if tc.legal {
			assert.NoErrorf(t, err, "pct=%d to=%s", tc.pct, tc.to)
		} else {
			assert.Errorf(t, err, "pct=%d to=%s", tc.pct, tc.to)
		}
	}
}

// TestTransition_RejectsPercentageOutOfRange proves Transition validates
// pct independently of Promote also doing so -- a direct caller of
// Transition (not just Promote) must not be able to claim a nonsense
// percentage is band-consistent with anything.
func TestTransition_RejectsPercentageOutOfRange(t *testing.T) {
	for _, pct := range []int{-1, 101, 1000} {
		err := Transition(views.StatusCanary, views.StatusCanary, pct)
		require.Errorf(t, err, "pct=%d", pct)
		assert.Contains(t, err.Error(), "range")
	}
}

// ---------------------------------------------------------------------
// Promote / Rollback: the database-backed appliers.
// ---------------------------------------------------------------------

// TestPromote_WalksCanaryThroughLive is the happy path from the brief,
// but against the real database: each step's persisted state is read back
// through views.CurrentStatus, not merely inferred from Promote returning
// nil.
func TestPromote_WalksCanaryThroughLive(t *testing.T) {
	db := openTestControl(t)
	v := registerView(t, db, "price")

	status, pct := currentState(t, db, "price", v)
	assert.Equal(t, views.StatusCanary, status)
	assert.Equal(t, 10, pct)

	withTx(t, db, func(tx *sql.Tx) error { return Promote(context.Background(), tx, "price", v, 50) })
	status, pct = currentState(t, db, "price", v)
	assert.Equal(t, views.StatusPromoting, status)
	assert.Equal(t, 50, pct)

	withTx(t, db, func(tx *sql.Tx) error { return Promote(context.Background(), tx, "price", v, 100) })
	status, pct = currentState(t, db, "price", v)
	assert.Equal(t, views.StatusLive, status)
	assert.Equal(t, 100, pct)

	withTx(t, db, func(tx *sql.Tx) error {
		return Rollback(context.Background(), tx, "price", v, "regression in production")
	})
	status, _ = currentState(t, db, "price", v)
	assert.Equal(t, views.StatusRolledBack, status)
}

// TestPromote_CanJumpStraightToLive proves canary -> live in one call is
// accepted, per this package's "no mandatory stop at promoting" decision.
func TestPromote_CanJumpStraightToLive(t *testing.T) {
	db := openTestControl(t)
	v := registerView(t, db, "price")

	withTx(t, db, func(tx *sql.Tx) error { return Promote(context.Background(), tx, "price", v, 100) })

	status, pct := currentState(t, db, "price", v)
	assert.Equal(t, views.StatusLive, status)
	assert.Equal(t, 100, pct)
}

// TestRollback_FromCanaryDirectly proves a canary can roll back without
// ever being promoted -- the DB-backed counterpart to
// TestTransition_CanaryCanRollBackWithoutPromotion, exercised through the
// real applier and read back from the real table.
func TestRollback_FromCanaryDirectly(t *testing.T) {
	db := openTestControl(t)
	v := registerView(t, db, "price")

	withTx(t, db, func(tx *sql.Tx) error { return Rollback(context.Background(), tx, "price", v, "bad definition") })

	status, _ := currentState(t, db, "price", v)
	assert.Equal(t, views.StatusRolledBack, status)
}

// TestRollback_PersistsReasonAndReadsBackExactly is the direct test for
// defect 2: Rollback must not discard its reason. It reads
// rollback_reason back with a plain SQL query, not through any function
// that could paper over the column being left NULL.
func TestRollback_PersistsReasonAndReadsBackExactly(t *testing.T) {
	db := openTestControl(t)
	v := registerView(t, db, "price")

	const reason = "price computation returned negative values in production"
	withTx(t, db, func(tx *sql.Tx) error { return Rollback(context.Background(), tx, "price", v, reason) })

	got := rollbackReason(t, db, "price", v)
	require.True(t, got.Valid, "rollback_reason must be recorded, not left NULL")
	assert.Equal(t, reason, got.String)
}

// TestRollback_IsTerminal proves a rolled-back version cannot be promoted
// and cannot be rolled back a second time, through the real appliers
// against the real table -- the DB-backed counterpart to
// TestTransition_RolledBackNeverLoops.
func TestRollback_IsTerminal(t *testing.T) {
	db := openTestControl(t)
	v := registerView(t, db, "price")

	withTx(t, db, func(tx *sql.Tx) error {
		return Rollback(context.Background(), tx, "price", v, "first rollback")
	})

	err := withTxErr(db, func(tx *sql.Tx) error { return Promote(context.Background(), tx, "price", v, 50) })
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrIllegalTransition)
	assert.Contains(t, err.Error(), "rolled_back")

	err = withTxErr(db, func(tx *sql.Tx) error { return Rollback(context.Background(), tx, "price", v, "second rollback") })
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrIllegalTransition)

	// Neither rejected call should have overwritten the first rollback's
	// reason -- confirms the illegal calls really were refused before any
	// write, not written and then reported as an error anyway.
	got := rollbackReason(t, db, "price", v)
	assert.Equal(t, "first rollback", got.String)
}

// TestPromote_RejectsNonIncreasingPercentage is the direct test for
// Promote's "percentage moves forward only" rule: an equal or lower
// percentage than what is already on the row is refused, even when the
// resulting status would technically be graph-legal.
func TestPromote_RejectsNonIncreasingPercentage(t *testing.T) {
	db := openTestControl(t)
	v := registerView(t, db, "price")
	// Register leaves it at canary/10.

	err := withTxErr(db, func(tx *sql.Tx) error { return Promote(context.Background(), tx, "price", v, 10) })
	require.Error(t, err, "equal to current percentage must be refused")
	assert.Contains(t, err.Error(), "increase")

	err = withTxErr(db, func(tx *sql.Tx) error { return Promote(context.Background(), tx, "price", v, 5) })
	require.Error(t, err, "lower than current percentage must be refused")
	assert.Contains(t, err.Error(), "increase")

	// Confirm neither rejected call actually changed anything.
	status, pct := currentState(t, db, "price", v)
	assert.Equal(t, views.StatusCanary, status)
	assert.Equal(t, 10, pct)
}

// TestPromote_RejectsReassertingLive proves the forward-only rule still
// applies once a view is already fully live: calling Promote(..., 100)
// again is refused, not treated as a harmless no-op.
func TestPromote_RejectsReassertingLive(t *testing.T) {
	db := openTestControl(t)
	v := registerView(t, db, "price")
	withTx(t, db, func(tx *sql.Tx) error { return Promote(context.Background(), tx, "price", v, 100) })

	err := withTxErr(db, func(tx *sql.Tx) error { return Promote(context.Background(), tx, "price", v, 100) })
	require.Error(t, err)
	assert.Contains(t, err.Error(), "increase")
}

// TestPromote_NonexistentViewOrVersionErrors and
// TestRollback_NonexistentViewOrVersionErrors cover defect: promoting or
// rolling back a view/version that was never registered must error,
// distinguishably (errors.Is), rather than silently doing nothing.
func TestPromote_NonexistentViewOrVersionErrors(t *testing.T) {
	db := openTestControl(t)

	err := withTxErr(db, func(tx *sql.Tx) error { return Promote(context.Background(), tx, "no_such_view", 1, 50) })
	require.Error(t, err)
	assert.True(t, errors.Is(err, views.ErrViewVersionNotFound))
	assert.Contains(t, err.Error(), "no_such_view")

	v := registerView(t, db, "price")
	err = withTxErr(db, func(tx *sql.Tx) error { return Promote(context.Background(), tx, "price", v+1, 50) })
	require.Error(t, err)
	assert.True(t, errors.Is(err, views.ErrViewVersionNotFound))
}

func TestRollback_NonexistentViewOrVersionErrors(t *testing.T) {
	db := openTestControl(t)

	err := withTxErr(db, func(tx *sql.Tx) error { return Rollback(context.Background(), tx, "no_such_view", 1, "because") })
	require.Error(t, err)
	assert.True(t, errors.Is(err, views.ErrViewVersionNotFound))
	assert.Contains(t, err.Error(), "no_such_view")

	v := registerView(t, db, "price")
	err = withTxErr(db, func(tx *sql.Tx) error { return Rollback(context.Background(), tx, "price", v+1, "because") })
	require.Error(t, err)
	assert.True(t, errors.Is(err, views.ErrViewVersionNotFound))
}

// TestCASStatus_LostRaceIsReportedNotClobbered is the direct test for the
// compare-and-swap requirement (defect 1): two real transactions against
// the live database, not a mock. tx1 reads the row's state before tx2's
// transition commits; tx2 then legally transitions the row and commits;
// tx1 -- still holding the now-stale status it read -- attempts the exact
// write Promote would have issued (views.CASStatus, the same function
// Promote and Rollback call), and must be told it lost the race (ok ==
// false, err == nil) rather than have its stale write silently clobber
// what tx2 already committed.
//
// This is deliberately written at the views.CurrentStatus/CASStatus level
// rather than by trying to pause partway through a single Promote call:
// Promote's read and write happen back-to-back inside one function with
// no injection point for a test to interleave from outside, so the only
// way to reproduce "read before the other writer's commit, write after
// it" deterministically -- without goroutines, timers, or flakiness -- is
// to drive the two steps Promote itself calls directly, in the order a
// real race would produce them. This exercises exactly the mechanism
// Promote and Rollback are built from, under the same READ COMMITTED
// isolation store.WithTx uses everywhere else in this project.
func TestCASStatus_LostRaceIsReportedNotClobbered(t *testing.T) {
	db := openTestControl(t)
	v := registerView(t, db, "price")
	ctx := context.Background()

	// tx1 reads the row's state first -- canary/10, straight after
	// Register -- before anything else has touched it.
	tx1, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx1.Rollback() //nolint:errcheck
	from1, pct1, err := views.CurrentStatus(ctx, tx1, "price", v)
	require.NoError(t, err)
	assert.Equal(t, views.StatusCanary, from1)
	assert.Equal(t, 10, pct1)

	// tx2 legally transitions the row and commits, changing what is
	// actually in the table out from under tx1's stale read.
	tx2, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	require.NoError(t, Promote(ctx, tx2, "price", v, 50))
	require.NoError(t, tx2.Commit())

	// tx1 now attempts the write Promote(ctx, tx1, "price", v, 30) would
	// have issued, using the from1/pct1 it read before tx2's commit. Under
	// READ COMMITTED, this UPDATE's WHERE clause evaluates against the
	// *current* committed row (status = 'promoting' now, not 'canary'), so
	// the compare-and-swap must not match.
	ok, err := views.CASStatus(ctx, tx1, "price", v, from1, views.StatusPromoting, pct1, 30, sql.NullString{})
	require.NoError(t, err, "a lost race is reported via the bool, not an error")
	assert.False(t, ok, "the stale write must not report success")
	require.NoError(t, tx1.Rollback())

	// The row must still hold exactly what tx2 committed -- untouched by
	// tx1's rejected attempt.
	status, pct := currentState(t, db, "price", v)
	assert.Equal(t, views.StatusPromoting, status)
	assert.Equal(t, 50, pct)
}

// TestState_SurvivesRestart applies a transition and commits it, then
// reads it back through an entirely independent *sql.DB -- a fresh
// connection pool, opened from scratch, sharing no Go-level state
// whatsoever with the one Promote ran against -- as close to "the process
// restarted" as a test gets without literally exec-ing a new binary. This
// is the direct test for defect 1's central complaint: nothing in this
// package should be able to "forget" a rollout decision on restart,
// because nothing here ever holds one anywhere except the database. (A
// brief-shaped in-memory StateMachine would report its construction-time
// default -- 'canary'/10 -- here, regardless of what was ever committed;
// that divergence is exactly defect 1.)
func TestState_SurvivesRestart(t *testing.T) {
	db := openTestControl(t)
	v := registerView(t, db, "price")

	withTx(t, db, func(tx *sql.Tx) error { return Promote(context.Background(), tx, "price", v, 60) })
	status, pct := currentState(t, db, "price", v)
	require.Equal(t, views.StatusPromoting, status)
	require.Equal(t, 60, pct)

	// A brand-new connection pool, entirely independent of db above --
	// nothing here is reachable from anything Promote touched.
	dsn := os.Getenv("TEST_DATABASE_URL")
	fresh, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	defer fresh.Close()
	require.NoError(t, fresh.PingContext(context.Background()))

	tx, err := fresh.BeginTx(context.Background(), nil)
	require.NoError(t, err)
	defer tx.Rollback() //nolint:errcheck
	gotStatus, gotPct, err := views.CurrentStatus(context.Background(), tx, "price", v)
	require.NoError(t, err)
	assert.Equal(t, views.StatusPromoting, gotStatus, "a fresh connection must read the committed status, not a default")
	assert.Equal(t, 60, gotPct)
}

// raceWinner runs `call` while another transaction holds an uncommitted
// promote of the same row to winnerPct, and returns call's error. The
// ordering is forced by the row lock, not by timing: call reads the old
// committed row, blocks on its UPDATE, and only then does the winner commit.
func raceWinner(t *testing.T, db *sql.DB, v, winnerPct int, call func(tx *sql.Tx) error) error {
	t.Helper()
	ctx := context.Background()

	winner, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer winner.Rollback() //nolint:errcheck // no-op once committed; unblocks the loser on failure
	require.NoError(t, Promote(ctx, winner, "price", v, winnerPct))

	loser, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() {
		err := call(loser)
		if err == nil {
			err = loser.Commit()
		} else {
			_ = loser.Rollback()
		}
		done <- err
	}()

	require.Eventually(t, func() bool {
		var n int
		err := db.QueryRowContext(ctx, `
			SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock' AND wait_event <> 'advisory'
		`).Scan(&n)
		return err == nil && n > 0
	}, 10*time.Second, 10*time.Millisecond, "the second writer never blocked on the row")

	require.NoError(t, winner.Commit())
	return <-done
}

// TestPromote_OverlappingPromoteLosesRace: both callers see promoting/20; the
// one asking for less writes second and must not lower the percentage.
func TestPromote_OverlappingPromoteLosesRace(t *testing.T) {
	db := openTestControl(t)
	v := registerView(t, db, "price")
	withTx(t, db, func(tx *sql.Tx) error { return Promote(context.Background(), tx, "price", v, 20) })

	err := raceWinner(t, db, v, 80, func(tx *sql.Tx) error {
		return Promote(context.Background(), tx, "price", v, 50)
	})

	assert.ErrorIs(t, err, ErrLostRace)
	status, pct := currentState(t, db, "price", v)
	assert.Equal(t, views.StatusPromoting, status)
	assert.Equal(t, 80, pct)
}

// TestRollback_RacingPromoteLosesRace: a rollback that read the percentage
// before a promote committed must not write that stale value back.
func TestRollback_RacingPromoteLosesRace(t *testing.T) {
	db := openTestControl(t)
	v := registerView(t, db, "price")
	withTx(t, db, func(tx *sql.Tx) error { return Promote(context.Background(), tx, "price", v, 20) })

	err := raceWinner(t, db, v, 80, func(tx *sql.Tx) error {
		return Rollback(context.Background(), tx, "price", v, "regression")
	})

	assert.ErrorIs(t, err, ErrLostRace)
	status, pct := currentState(t, db, "price", v)
	assert.Equal(t, views.StatusPromoting, status)
	assert.Equal(t, 80, pct)
	assert.False(t, rollbackReason(t, db, "price", v).Valid)
}
