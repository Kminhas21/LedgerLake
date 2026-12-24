package views

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// Status is one of the four values materialized_views.status's CHECK
// constraint allows (migrations/004_views.up.sql: 'canary', 'promoting',
// 'live', 'rolled_back'). Defining it as a named type rather than passing
// bare strings around means a typo like "promotign" or "Live" fails to
// compile instead of reaching Postgres and dying on the CHECK constraint
// at runtime, or -- worse, if it happened to be a *valid* status spelled
// wrong on purpose somewhere -- silently doing the wrong thing. The
// compiler now catches what used to be caught only by the database, and
// only at the moment a write actually ran.
type Status string

const (
	StatusCanary     Status = "canary"
	StatusPromoting  Status = "promoting"
	StatusLive       Status = "live"
	StatusRolledBack Status = "rolled_back"
)

// ErrViewVersionNotFound is returned (wrapped) by CurrentStatus when no
// materialized_views row exists for the given (view_name, version) --
// either the view was never registered, or the version number was never
// assigned. internal/control checks for this with errors.Is rather than
// string-matching, so its own error text is free to change without
// breaking callers that only care "did this view/version exist".
var ErrViewVersionNotFound = errors.New("views: no such view version")

// StatusForPct derives the rollout status implied by a percentage alone,
// from the same band boundaries Promote (registry.go) has always used.
// It is factored out into its own named function -- rather than left as
// the switch inlined in Promote -- so that internal/control's transition
// logic can derive "what status does this percentage mean" the identical
// way Promote does, instead of maintaining a second copy of the >10/>=100
// thresholds that could silently drift out of sync with this one. See the
// doc comment on CanaryMaxPct/LiveMinPct below for what the bands mean and
// why the canary-band boundary sits where it does.
func StatusForPct(pct int) Status {
	switch {
	case pct >= LiveMinPct:
		return StatusLive
	case pct > CanaryMaxPct:
		return StatusPromoting
	default:
		return StatusCanary
	}
}

// CurrentStatus reads one view version's status and rollout percentage.
//
// This lives here, not in internal/control, because this package owns
// materialized_views and -- per this file's package doc comment -- stays
// its only reader/writer of record. internal/control's transition applier
// calls this as the "read" half of its read-check-write sequence; the
// "check" (is the read-to-target transition legal) is control's job, and
// deliberately does not happen here.
func CurrentStatus(ctx context.Context, tx *sql.Tx, viewName string, version int) (Status, int, error) {
	var status Status
	var pct int
	err := tx.QueryRowContext(ctx, `
		SELECT status, rollout_pct FROM materialized_views
		WHERE view_name = $1 AND version = $2
	`, viewName, version).Scan(&status, &pct)
	if errors.Is(err, sql.ErrNoRows) {
		return "", 0, fmt.Errorf("views: current status: %s v%d: %w", viewName, version, ErrViewVersionNotFound)
	}
	if err != nil {
		return "", 0, fmt.Errorf("views: current status: %s v%d: %w", viewName, version, err)
	}
	return status, pct, nil
}

// CASStatus writes a new status, rollout percentage, and (optionally) a
// rollback reason for one view version -- but only if its status and rollout
// percentage are still exactly `from` and `fromPct` at the moment the UPDATE
// actually runs (status alone misses a promote within one band). Those two
// predicates in the WHERE below are the entire compare-and-swap: folding
// "is this still the row I decided about" into the same statement that
// changes it, rather than checking it with a separate SELECT first, is what
// makes the write atomic against a concurrent writer under READ COMMITTED. A
// read-then-write pair that checks in one statement and writes in another has
// a window between them where another transaction can commit a change; this
// project has already
// paid for that lesson once (Task 5's finalized-row guard was moved from a
// check-then-act pattern back to a DML predicate after it proved racy
// under READ COMMITTED -- see internal/store/reorg_store.go's MarkOrphaned
// doc comment). CASStatus is built the way that fix landed the first time.
//
// It returns (false, nil) -- not an error -- when the compare failed
// because another writer already changed the row's status or percentage: that is a
// normal, expected outcome under concurrency (a lost race), not a
// programming error, and callers (internal/control) need to be able to
// tell the two apart from an actual write failure. Distinguishing "no
// such row at all" is CurrentStatus's job, called before this -- by the
// time CASStatus runs, the caller already knows the row exists and is
// only asking "does it still say what I read".
//
// Legality of the transition itself -- whether `from` -> `to` is even a
// sane move -- is not this function's job either. It trusts the caller
// (internal/control's Transition) already decided that; CASStatus's only
// job is making the write atomic.
//
// reason is applied via COALESCE, so a Promote-style call (an invalid/
// unset sql.NullString) leaves whatever rollback_reason is already there
// untouched, while a Rollback-style call (reason.Valid == true) overwrites
// it -- the same "only a rollback sets this column" contract Rollback
// (below, and in registry.go) already establishes.
//
// promoted_at advances to now() for every non-rollback write, matching the
// unconditional `promoted_at = now()` registry.go's own Promote has always
// done on every call regardless of which band it lands in -- this field
// means "the last time a rollout decision touched this row's percentage",
// not "the moment it specifically reached live". Rollback (here and in
// registry.go) has never touched it, since a rollback doesn't change how
// much traffic the version *was* receiving, only what it is now.
func CASStatus(ctx context.Context, tx *sql.Tx, viewName string, version int, from, to Status, fromPct, pct int, reason sql.NullString) (bool, error) {
	res, err := tx.ExecContext(ctx, `
		UPDATE materialized_views
		SET status = $1,
		    rollout_pct = $2,
		    rollback_reason = COALESCE($3, rollback_reason),
		    promoted_at = CASE WHEN $1 <> 'rolled_back' THEN now() ELSE promoted_at END
		WHERE view_name = $4 AND version = $5 AND status = $6 AND rollout_pct = $7
	`, string(to), pct, reason, viewName, version, string(from), fromPct)
	if err != nil {
		return false, fmt.Errorf("views: apply status %s v%d (%s -> %s): %w", viewName, version, from, to, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("views: apply status %s v%d: rows affected: %w", viewName, version, err)
	}
	return n > 0, nil
}
