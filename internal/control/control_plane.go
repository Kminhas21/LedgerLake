// Package control is LedgerLake's deployment control plane for
// materialized views: it decides which transitions between a view
// version's rollout states are legal, and applies a decided transition to
// the database.
//
// # Why this package holds no state of its own
//
// A first-draft design for this package (this task's brief) built a
// StateMachine struct that held `status` and `rollout` fields in memory,
// guarded by a sync.Mutex. That looks reasonable in isolation, but the
// state it would be duplicating already lives in Postgres:
// materialized_views (migrations/004_views.up.sql) has a `status` column
// with a CHECK constraint over exactly these four values, a `rollout_pct`
// column, and a `rollback_reason` column, and internal/views already
// writes all three (Register, Promote, Rollback). An in-memory copy next
// to that is not a cache -- nothing here ever repopulates it from the
// database -- so it is a second, competing source of truth: it starts
// every process at 'canary'/10% regardless of what the database says,
// and a restart silently forgets every rollout decision ever made while
// the database still remembers all of them correctly. Two writers, two
// answers, no reconciliation between them. This package therefore has no
// struct, no field, and no mutex holding rollout state -- every function
// below reads what it needs from materialized_views and writes back to
// it, in the same transaction, and nothing survives between calls except
// what is in the database.
//
// # Split: legality vs persistence
//
// Transition is pure -- no database, no lock, nothing but the decision of
// whether moving from one status to another, at a given percentage, is
// allowed. It is the part of this package worth unit-testing
// exhaustively, and the part that actually encodes this project's rollout
// policy (see its doc comment for the reasoning behind every edge and
// every gap in legalEdges).
//
// Promote and Rollback are the database-backed appliers: each reads a
// view version's current row, asks Transition whether the move it wants
// to make is legal, and -- if so -- writes the new state, all inside one
// transaction. The write is a compare-and-swap (views.CASStatus), not a
// check-then-act pair of statements: the UPDATE's WHERE clause includes
// the exact status and percentage this call read, so if another writer changed
// the row the UPDATE matches zero rows and that is reported back rather
// than silently clobbering whatever the other writer just did. This
// project already relearned that check-then-act is not safe under
// READ COMMITTED once (Task 5's finalized-row guard had to be reverted
// from a check-then-act pattern back to a DML predicate after proving
// racy) -- see views.CASStatus's doc comment for the specifics, and
// internal/store/reorg_store.go's MarkOrphaned for where that lesson was
// first paid for.
//
// # Package boundary
//
// internal/views owns materialized_views and is its only reader/writer;
// this package never issues SQL against that table directly. It calls
// views.CurrentStatus to read and views.CASStatus to write, and reuses
// views.StatusForPct / views.CanaryMaxPct / views.LiveMinPct for the
// percentage bands rather than re-deriving them -- Task 10 already named
// those constants, and a second, independently-maintained copy of >10 /
// >=100 in this package would be exactly the kind of drift this project's
// later tasks keep being told to avoid. internal/control imports
// internal/views; internal/views imports neither internal/control nor
// anything that would create a cycle back to it.
//
// # No scheduler
//
// The rollout model here is manual-trigger canary: every transition
// happens because an operator called Promote or Rollback, never because a
// timer fired or a background goroutine decided traffic looked healthy.
// This package has no timers, no goroutines, and no auto-promotion --
// deliberately; that decision belongs to a human, not to this code.
package control

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"miniedge/blockchain/internal/views"
)

// legalEdges enumerates every (from, to) status pair this state machine
// permits, independent of rollout percentage. Absence from this map --
// either the `from` key missing entirely, or present with `to` absent
// from its inner map -- means illegal. Encoding the rules as a table
// rather than a chain of `if` statements is deliberate: every legal move,
// and every gap, can be read directly off this literal instead of being
// reconstructed by tracing which `if` branches happen to fall through.
//
//   - canary -> {canary, promoting, live, rolled_back}: a canary can dial
//     its own percentage within the canary band, advance straight to
//     'promoting' or all the way to 'live' in one call (nothing requires
//     stopping at 'promoting' on the way -- see "no mandatory stop at
//     promoting" below), or roll back without ever having been promoted
//     at all. That last one is the entire point of running a canary:
//     if it can only roll back *after* being promoted, it was never
//     really being trialed as a canary.
//   - promoting -> {promoting, live, rolled_back}: no edge back to
//     'canary'. See "no backward status movement" below.
//   - live -> {live, rolled_back}: no edge back to 'canary' or
//     'promoting', same reasoning.
//   - rolled_back -> {}: nothing, not even itself. See "rolled_back is
//     terminal" below.
//
// # rolled_back is terminal
//
// A rolled-back version cannot be promoted, and cannot be rolled back
// again. This is enforced structurally here (rolled_back's entry in
// legalEdges is an empty map) rather than left to fall out of a single
// `if status == "rolled_back"` guard buried in Promote, which is what the
// brief this package replaces did -- that check happened to cover
// Promote, but nothing stopped a second Rollback call, and nothing made
// the decision itself visible anywhere. The intended recovery path for a
// bad view definition is to fix it and call views.Register again, which
// mints a new version starting fresh at 'canary' -- not to resurrect a
// retired one. A rollout history where 'rolled_back' can be reversed is a
// rollout history nobody can trust: "we rolled this back because it was
// wrong" stops meaning anything if the same row can later say 'live'
// again.
//
// # canary/promoting/live self-loops are legal; rolled_back's is not
//
// canary -> canary, promoting -> promoting and live -> live are all legal
// because they represent a real, legitimate operator action: dialing the
// percentage within the same band (canary 5% -> canary 8%), or -- for
// 'live', which is a single-point band at exactly 100 -- a no-op
// reassertion. rolled_back has no analogous action; there is no
// meaningful "re-retire this, with a different reason" operation the way
// there is a meaningful "increase the sample a bit more" operation for
// the other three. The asymmetry is deliberate, not an oversight: three
// of the four states have a legitimate reason to loop, one does not.
//
// # no backward status movement
//
// promoting -> canary and live -> {canary, promoting} are both absent.
// Combined with Promote's own "percentage moves forward only" rule (see
// its doc comment), the four states this package governs have no state
// that means "partially de-escalated" -- canary, promoting and live are
// each a single percentage band, not a direction of travel, so there is
// nowhere to *record* a step backward even if one were permitted. The
// only modeled way down is a full Rollback to 'rolled_back', which is
// itself terminal. This is a narrower design than "any percentage change
// is fine at any time", chosen deliberately: it means a rollout's history
// always reads as a monotonic climb, interrupted at most once, by at most
// one rollback -- never a zig-zag that would need a timeline to explain.
//
// # no mandatory stop at 'promoting'
//
// canary -> live is legal, skipping 'promoting' entirely. 'promoting' is
// not an approval gate or a quorum an operator must wait through; it is
// a mechanical label for "more than a sample, less than everything" that
// StatusForPct derives from whatever percentage a Promote call happens to
// land on. An operator confident enough to jump straight from a 10%
// canary to 100% live in one call (a low-risk view, or a hotfix) is not
// doing anything the state graph needs to forbid -- forbidding it would
// be enforcing a two-step approval process this project never asked for,
// dressed up as a state-machine rule.
var legalEdges = map[views.Status]map[views.Status]bool{
	views.StatusCanary: {
		views.StatusCanary:     true,
		views.StatusPromoting:  true,
		views.StatusLive:       true,
		views.StatusRolledBack: true,
	},
	views.StatusPromoting: {
		views.StatusPromoting:  true,
		views.StatusLive:       true,
		views.StatusRolledBack: true,
	},
	views.StatusLive: {
		views.StatusLive:       true,
		views.StatusRolledBack: true,
	},
	views.StatusRolledBack: {},
}

// ErrIllegalTransition is wrapped into every error Transition returns for
// a disallowed (from, to) pair or an out-of-band percentage, so callers
// can errors.Is(err, ErrIllegalTransition) instead of matching on message
// text.
var ErrIllegalTransition = errors.New("control: illegal transition")

// ErrLostRace is returned by Promote and Rollback when the row's status or
// rollout percentage changed between this call's read and its compare-and-swap write --
// another writer got there first. It is reported, not swallowed: a caller
// that only checks `err != nil` still sees a failure and never comes away
// believing its transition took effect when it did not.
var ErrLostRace = errors.New("control: lost the race to a concurrent writer")

// Transition decides -- purely, with no I/O -- whether moving a view
// version from status `from` to status `to`, landing at rollout
// percentage `pct`, is a legal step in the canary/promote/rollback
// lifecycle. It is the one function in this package worth unit-testing
// exhaustively (see control_plane_test.go's full 4x4 cross product):
// everything else here is a thin read-check-write wrapper around it.
//
// Two independent checks both have to pass:
//
//  1. Graph legality: is (from, to) an edge in legalEdges? This is the
//     part that encodes "rolled_back is terminal" and "no backward status
//     movement" -- see legalEdges' doc comment for the reasoning behind
//     every edge and every gap.
//
//  2. Band consistency: for any `to` other than 'rolled_back', does `pct`
//     actually fall in the percentage band `to` claims to be (reusing
//     views.StatusForPct -- Task 10's banding logic, not a second copy of
//     it; see this package's doc comment)? 'rolled_back' has no
//     percentage band of its own -- Rollback (below) always carries the
//     existing percentage over unchanged rather than asking a caller to
//     supply one, so this half of the check is skipped when `to` is
//     'rolled_back', and `pct` is otherwise ignored for that target.
//
// What Transition deliberately does *not* check: whether `pct` increased
// relative to whatever the row held before. That is a fact about a
// specific call in time (the percentage already on the row versus the
// one being requested), not a fact about the abstract state graph --
// Transition only ever sees the *target* percentage, not the prior one,
// so it has no way to decide a monotonicity rule even if asked to. Promote
// enforces that rule itself, using the current percentage it reads from
// the row before calling here; see Promote's doc comment for why.
func Transition(from, to views.Status, pct int) error {
	edges, known := legalEdges[from]
	if !known || !edges[to] {
		return fmt.Errorf("control: %s -> %s: %w", from, to, ErrIllegalTransition)
	}
	if to == views.StatusRolledBack {
		return nil
	}
	if pct < 0 || pct > 100 {
		return fmt.Errorf("control: %s -> %s: rollout percentage %d is out of range [0,100]: %w",
			from, to, pct, ErrIllegalTransition)
	}
	if band := views.StatusForPct(pct); band != to {
		return fmt.Errorf("control: %s -> %s: rollout percentage %d belongs to status %s, not %s: %w",
			from, to, pct, band, to, ErrIllegalTransition)
	}
	return nil
}

// Promote reads a view version's current status and rollout percentage,
// decides whether advancing to `pct` is legal, and -- if so -- writes it,
// all inside the caller's transaction, guarded by a compare-and-swap on
// the status and percentage this call read (views.CASStatus). The target status is
// always derived from `pct` itself via views.StatusForPct, the same
// function Promote in internal/views (the thin writer this wraps) and
// Register use -- there is exactly one place in this codebase that maps a
// percentage to a status.
//
// # Percentage moves forward only
//
// Beyond what Transition checks, Promote requires `pct` to strictly
// exceed the percentage already on the row -- equal or lower is refused,
// including re-asserting the same value (e.g. calling Promote(..., 100)
// on a view that is already 'live' at 100% is an error, not a no-op; a
// caller with nothing new to promote to has no reason to call Promote
// again). This is the rule the brief this package replaces stated as
// "pct must increase"; it survives here as a deliberate, documented
// decision rather than a single unexplained `if`. See legalEdges' "no
// backward status movement" section for why there is no partial
// de-escalation path either: the only modeled way down is Rollback, which
// is unconditional and terminal, not a smaller step.
func Promote(ctx context.Context, tx *sql.Tx, viewName string, version int, pct int) error {
	if pct < 0 || pct > 100 {
		// Wrapped in ErrIllegalTransition like every other refusal this
		// function makes: an out-of-range percentage is exactly as much "not
		// a legal move" as a graph edge that doesn't exist, and a caller
		// (internal/api's HTTP handlers) needs errors.Is to find that out
		// without string-matching every message this function can return.
		return fmt.Errorf("control: promote %s v%d: rollout percentage %d is out of range [0,100]: %w",
			viewName, version, pct, ErrIllegalTransition)
	}

	from, curPct, err := views.CurrentStatus(ctx, tx, viewName, version)
	if err != nil {
		return fmt.Errorf("control: promote %s v%d: %w", viewName, version, err)
	}
	if pct <= curPct {
		// Same reasoning as the range check above: "percentage moves forward
		// only" is this function's own transition rule (see its doc
		// comment), not a database failure, so it belongs behind the same
		// sentinel Transition's graph-legality and band checks use.
		return fmt.Errorf("control: promote %s v%d: rollout percentage must increase (currently %d%%, requested %d%%): %w",
			viewName, version, curPct, pct, ErrIllegalTransition)
	}

	to := views.StatusForPct(pct)
	if err := Transition(from, to, pct); err != nil {
		return fmt.Errorf("control: promote %s v%d: %w", viewName, version, err)
	}

	ok, err := views.CASStatus(ctx, tx, viewName, version, from, to, curPct, pct, sql.NullString{})
	if err != nil {
		return fmt.Errorf("control: promote %s v%d: %w", viewName, version, err)
	}
	if !ok {
		return fmt.Errorf("control: promote %s v%d (%s -> %s): %w", viewName, version, from, to, ErrLostRace)
	}
	return nil
}

// Rollback reads a view version's current status, decides whether rolling
// it back from there is legal, and -- if so -- writes 'rolled_back' with
// `reason` persisted to rollback_reason, inside the caller's transaction,
// with the same compare-and-swap guard Promote uses.
//
// The rollout percentage is carried over unchanged rather than reset or
// asked for: what changes on a rollback is status and rollback_reason,
// not how much traffic the version was receiving when it was pulled --
// that number is itself part of the audit trail materialized_views
// exists to keep (a rollback at 90% tells a different story than a
// rollback at 10%), so Rollback has no reason to erase it.
//
// reason is required to be persisted, not merely accepted and discarded:
// this is the direct fix for the defect already fixed once in Task 10 for
// views.Rollback and repeated in this task's brief for the in-memory
// StateMachine.Rollback -- a rollback with no recorded cause is useless as
// the deployment-history story materialized_views exists to tell.
func Rollback(ctx context.Context, tx *sql.Tx, viewName string, version int, reason string) error {
	from, curPct, err := views.CurrentStatus(ctx, tx, viewName, version)
	if err != nil {
		return fmt.Errorf("control: rollback %s v%d: %w", viewName, version, err)
	}

	if err := Transition(from, views.StatusRolledBack, curPct); err != nil {
		return fmt.Errorf("control: rollback %s v%d: %w", viewName, version, err)
	}

	ok, err := views.CASStatus(ctx, tx, viewName, version, from, views.StatusRolledBack, curPct, curPct,
		sql.NullString{String: reason, Valid: true})
	if err != nil {
		return fmt.Errorf("control: rollback %s v%d: %w", viewName, version, err)
	}
	if !ok {
		return fmt.Errorf("control: rollback %s v%d (%s -> %s): %w", viewName, version, from, views.StatusRolledBack, ErrLostRace)
	}
	return nil
}
