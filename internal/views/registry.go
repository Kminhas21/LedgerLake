// Package views computes LedgerLake's derived read models -- rolling
// volume, spot price and 1-minute OHLC candles -- from swap_events, and
// tracks which version of each view definition is live via the
// materialized_views registry (migrations/004_views.up.sql).
//
// # Scope boundary
//
// This package owns materialized_views: it is the only package that reads
// or writes that table (internal/control, which owns the rollout *state
// machine*, calls into CurrentStatus/CASStatus below rather than issuing
// its own SQL against it). What lives here is registering a definition
// (Register) and reading/writing a rollout decision as a validated,
// compare-and-swap write (Promote, Rollback, CASStatus). Promote and
// Rollback are thin writers: they check the inputs are well-formed and
// that the row they target exists, then write.
//
// Deciding *whether* a given transition is legal -- can a 'rolled_back'
// version return to 'live', can 'canary' roll back directly without ever
// being promoted, and so on -- is internal/control's job, not this
// package's. See status.go's CurrentStatus/CASStatus, which split "read
// the row" and "write it atomically" apart from "is this move allowed"
// specifically so control can own the latter without this package growing
// a second, competing notion of legality.
package views

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// Definition is one versioned view definition: what to compute (Kind) and
// its parameters. It is stored verbatim, as JSON, in
// materialized_views.definition.
type Definition struct {
	ViewName string          `json:"view_name"`
	Kind     string          `json:"kind"` // "rolling_volume" | "price" | "ohlc"
	Params   json.RawMessage `json:"params"`
}

// Hash returns a stable content hash of d, used to tell whether a
// re-registration actually changed the definition.
//
// It hashes a canonical JSON serialization of the whole struct rather than
// concatenating fields with a "|" separator. A separator is not
// collision-free: Definition{ViewName: "a|b", Kind: "c"} and
// Definition{ViewName: "a", Kind: "b|c"} join to the identical string
// "a|b|c|" and would hash equal even though they are different
// definitions. json.Marshal's field order is fixed by the struct
// definition (Go encodes struct fields in declaration order), so two calls
// with equal field values always produce byte-identical output and this
// method is deterministic across calls.
func (d Definition) Hash() string {
	b, err := json.Marshal(d)
	if err != nil {
		// Definition's fields are two strings and a json.RawMessage
		// ([]byte); none of encoding/json's failure modes (cyclic data,
		// channels, funcs, unsupported types) can occur for this type. A
		// panic here means the struct grew a field that can fail to
		// marshal, which needs a human to look at it rather than a
		// silently wrong hash.
		panic(fmt.Sprintf("views: definition hash: %v", err))
	}
	return hashBytes(b)
}

func hashBytes(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// initialRolloutPct is the rollout percentage a freshly Register'd
// definition starts at: enough real traffic to validate it (10%) without
// being anything close to fully live.
const initialRolloutPct = 10

// Register inserts a new version of a view definition, starting in
// 'canary' status at initialRolloutPct. Versions are assigned per
// view_name, starting at 1.
//
// # A known, accepted race in the version number
//
// The next version number is computed with `SELECT MAX(version)+1 ...`
// inside the INSERT rather than drawn from a per-view sequence. Under READ
// COMMITTED (see store.WithTx's isolation level, which callers of this
// function run under) two concurrent Register calls for the same
// view_name can both read the same MAX(version) and attempt to insert the
// same next version. This was considered and accepted, not missed: the
// PRIMARY KEY on (view_name, version) turns that race into a loud unique-
// violation error for whichever transaction commits second, rather than
// silent data corruption or a lost registration. Register happens at
// deploy time, not in a request hot path, so "the loser gets a clear error
// and retries" is an acceptable outcome here in a way it would not be for,
// say, appending swap events.
func Register(ctx context.Context, tx *sql.Tx, d Definition) (int, error) {
	body, err := json.Marshal(d)
	if err != nil {
		return 0, fmt.Errorf("views: register %s: marshal definition: %w", d.ViewName, err)
	}
	hash := hashBytes(body)

	var version int
	err = tx.QueryRowContext(ctx, `
		INSERT INTO materialized_views (view_name, version, definition_hash, definition, status, rollout_pct)
		VALUES ($1,
		        COALESCE((SELECT MAX(version) + 1 FROM materialized_views WHERE view_name = $1), 1),
		        $2, $3::jsonb, $5, $4)
		RETURNING version
	`, d.ViewName, hash, body, initialRolloutPct, string(StatusCanary)).Scan(&version)
	if err != nil {
		return 0, fmt.Errorf("views: register %s: %w", d.ViewName, err)
	}
	return version, nil
}

// Rollout status bands. StatusForPct (status.go) derives one of the first
// three from a percentage; 'rolled_back' has no band -- it is never
// reached by percentage alone, only by an explicit Rollback.
//
//   - [0, CanaryMaxPct]: 'canary'. initialRolloutPct (10) lands exactly on
//     this band's upper edge, so registering a view and then calling
//     Promote(..., 10) leaves it at 'canary' -- that is deliberate, not an
//     off-by-one. 10% is the canary sampling rate a fresh registration
//     already starts at; restating the same number is not a promotion and
//     should not read as one.
//   - (CanaryMaxPct, LiveMinPct): 'promoting'. More traffic than a sample,
//     less than all of it.
//   - [LiveMinPct, 100]: 'live'. Fully rolled out.
//
// Exported so internal/control can derive a target status from a
// percentage the same way this package does, instead of maintaining a
// second copy of these thresholds that could drift out of sync with this
// one -- see status.go's StatusForPct.
const (
	CanaryMaxPct = initialRolloutPct // <= this: 'canary'
	LiveMinPct   = 100               // >= this: 'live'; between the two: 'promoting'
)

// Promote sets a view version's rollout percentage and derives its status
// from the band it falls in (see the consts above). pct must be in
// [0, 100]; anything else is refused rather than clamped, since a caller
// passing 150 almost certainly made a units mistake worth surfacing rather
// than silently capping.
//
// An UPDATE matching no row -- an unregistered view name, or a version
// that was never registered -- is reported as an error naming both, rather
// than succeeding with nothing changed. A silent no-op here would let a
// typo'd rollout look like it took effect.
func Promote(ctx context.Context, tx *sql.Tx, viewName string, version, pct int) error {
	if pct < 0 || pct > 100 {
		return fmt.Errorf("views: promote %s v%d: rollout percentage %d is out of range [0,100]",
			viewName, version, pct)
	}

	status := StatusForPct(pct)

	res, err := tx.ExecContext(ctx, `
		UPDATE materialized_views
		SET rollout_pct = $1, status = $2, promoted_at = now()
		WHERE view_name = $3 AND version = $4
	`, pct, string(status), viewName, version)
	if err != nil {
		return fmt.Errorf("views: promote %s v%d: %w", viewName, version, err)
	}
	return requireRowMatched(res, "promote", viewName, version)
}

// Rollback marks a view version 'rolled_back' and records why.
//
// reason is stored in materialized_views.rollback_reason rather than
// discarded. materialized_views is this project's deployment-history
// record for views, and a rollback with no recorded cause is useless as an
// audit trail -- the whole point of keeping the row is to be able to answer
// "why did we pull this back" later, and nothing else here records that.
func Rollback(ctx context.Context, tx *sql.Tx, viewName string, version int, reason string) error {
	res, err := tx.ExecContext(ctx, `
		UPDATE materialized_views
		SET status = $1, rollback_reason = $2
		WHERE view_name = $3 AND version = $4
	`, string(StatusRolledBack), reason, viewName, version)
	if err != nil {
		return fmt.Errorf("views: rollback %s v%d: %w", viewName, version, err)
	}
	return requireRowMatched(res, "rollback", viewName, version)
}

// requireRowMatched turns a zero-row UPDATE into a named error instead of a
// silent success. Both Promote and Rollback target exactly one primary key
// (view_name, version), so "zero rows" always means that key does not
// exist.
func requireRowMatched(res sql.Result, op, viewName string, version int) error {
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("views: %s %s v%d: reading rows affected: %w", op, viewName, version, err)
	}
	if n == 0 {
		return fmt.Errorf("views: %s: no registered view %q at version %d", op, viewName, version)
	}
	return nil
}
