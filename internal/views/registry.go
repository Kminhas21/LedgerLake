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
// its own SQL against it). Exactly three things live here: registering a
// definition (Register), reading a version's current rollout state
// (CurrentStatus), and writing a new one atomically (CASStatus).
//
// Deciding *whether* a given transition is legal -- can a 'rolled_back'
// version return to 'live', can 'canary' roll back directly without ever
// being promoted, and so on -- is internal/control's job, not this
// package's. See status.go's CurrentStatus/CASStatus, which split "read
// the row" and "write it atomically" apart from "is this move allowed"
// specifically so control can own the latter without this package growing
// a second, competing notion of legality.
//
// # There is deliberately no views.Promote or views.Rollback
//
// There used to be: thin writers that set rollout_pct/status, or
// rolled_back/rollback_reason, with no notion of whether the move was
// legal. Once internal/control existed they had no caller -- control
// applies every transition through CurrentStatus + CASStatus instead --
// and what remained was an exported function pair whose names collided
// with control's, where only control's is ever correct to call. A reader
// (or an editor) reaching for the wrong Promote would have written a
// percentage without ever checking whether a retired version was being
// revived, silently defeating the entire state machine. They are gone
// rather than unexported: nothing in this package needs them either, and
// a private copy of a footgun is still a footgun to whoever edits here
// next. Everything they did is reachable through CASStatus, guarded.
package views

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
)

// Definition is one versioned view definition: what to compute (Kind) and
// its parameters. It is stored verbatim, as JSON, in
// materialized_views.definition.
type Definition struct {
	ViewName string          `json:"view_name"`
	Kind     string          `json:"kind"` // one of KnownKinds
	Params   json.RawMessage `json:"params"`
}

// KnownKinds is every Definition.Kind this package has code to compute:
// rolling_volume.go, price.go and ohlc.go, one apiece. It is exported so a
// caller taking a kind from outside the process (internal/api's
// RegisterView, which reads one out of an HTTP request body) can refuse an
// unimplementable definition before it is stored, rather than after —
// a registered kind nothing evaluates would list, promote and reach 'live'
// exactly like a working one while producing no output at all.
//
// A map rather than a slice because every use is a membership test. Callers
// must not write to it; KindNames below is the read-only view for building
// an error message.
var KnownKinds = map[string]bool{
	"rolling_volume": true,
	"price":          true,
	"ohlc":           true,
}

// KindNames returns KnownKinds' keys in a stable order, for error messages
// that list what a caller could have said instead. Sorted rather than
// ranged in map order so the same bad request always produces the same
// message — a response body that reshuffles between two identical calls is
// untestable and reads as a bug to whoever hits it.
func KindNames() []string {
	names := make([]string, 0, len(KnownKinds))
	for k := range KnownKinds {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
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

// InitialRolloutPct is the rollout percentage a freshly Register'd
// definition starts at: enough real traffic to validate it (10%) without
// being anything close to fully live.
//
// Exported so internal/api's RegisterView can report it in the 201 response
// body without hardcoding a second copy of the number — a response that
// claims 10% while this constant says something else would be a lie the
// compiler could not catch.
const InitialRolloutPct = 10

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
	`, d.ViewName, hash, body, InitialRolloutPct, string(StatusCanary)).Scan(&version)
	if err != nil {
		return 0, fmt.Errorf("views: register %s: %w", d.ViewName, err)
	}
	return version, nil
}

// Rollout status bands. StatusForPct (status.go) derives one of the first
// three from a percentage; 'rolled_back' has no band -- it is never
// reached by percentage alone, only by an explicit rollback.
//
//   - [0, CanaryMaxPct]: 'canary'. InitialRolloutPct (10) lands exactly on
//     this band's upper edge, so registering a view and then promoting it
//     to 10% leaves it at 'canary' -- that is deliberate, not an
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
	CanaryMaxPct = InitialRolloutPct // <= this: 'canary'
	LiveMinPct   = 100               // >= this: 'live'; between the two: 'promoting'
)
