package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// ErrSchemaOutOfDate reports that the database is missing a migration this
// build requires. It is a sentinel so a caller can tell "your schema is
// behind" apart from "the database is unreachable" without matching on
// message text.
var ErrSchemaOutOfDate = errors.New("store: database schema is missing a required migration")

// schemaRequirement is one thing the code needs the schema to support,
// paired with the migration that provides it and a probe that answers
// whether it is there yet.
//
// Probes run inside a transaction that is always rolled back, and come in
// two kinds, chosen per requirement rather than uniformly:
//
//   - A *presence* requirement ("does this table exist at all") is answered
//     with to_regclass, which is a catalog lookup. There is nothing subtler
//     to ask: a table either resolves or it does not, and no amount of
//     executing a real statement would distinguish more cases than that.
//     001, 002 and 004 are all of this kind.
//   - A *behaviour* requirement is answered by attempting the real
//     operation. 003 is the only one so far: it needs commit_log.operation
//     to accept 'restore', so the probe INSERTs a row with that operation
//     and lets the CHECK constraint answer. Reading pg_constraint instead
//     would answer an easier, different question — a constraint that was
//     renamed, or a second CHECK added on the same column, makes the
//     catalog look right while the write still fails.
//
// The rule when adding one: ask the database the same question the running
// code will ask it, and no weaker one.
type schemaRequirement struct {
	migration string
	needs     string
	probe     func(context.Context, *sql.Tx) error
}

// schemaRequirements is checked in order, so the earliest missing migration
// is the one reported. Add a row here whenever a migration becomes a
// runtime dependency.
var schemaRequirements = []schemaRequirement{
	{
		migration: "001_init.up.sql",
		needs:     "the swap_events and commit_log tables",
		probe: func(ctx context.Context, tx *sql.Tx) error {
			return tablesExist(ctx, tx, "swap_events", "commit_log")
		},
	},
	{
		migration: "002_confidence_tier.up.sql",
		needs:     "the blocks table",
		probe: func(ctx context.Context, tx *sql.Tx) error {
			return tablesExist(ctx, tx, "blocks")
		},
	},
	{
		migration: "003_commit_log_restore.up.sql",
		needs:     "commit_log.operation to accept 'restore'",
		probe: func(ctx context.Context, tx *sql.Tx) error {
			// version_id is supplied explicitly so the probe cannot consume
			// a real version number from the sequence; the transaction is
			// rolled back either way.
			_, err := tx.ExecContext(ctx, `
				INSERT INTO commit_log (version_id, table_name, operation, affected_row_count)
				VALUES (-1, 'schema_probe', 'restore', 0)
			`)
			return err
		},
	},
	{
		// materialized_views and view_output were deliberately left out of
		// this list when migration 004 was written: at that point only
		// internal/views read or wrote them, and internal/views' own tests
		// open the database directly, so nothing that ran VerifySchema
		// depended on 004 yet. cmd/api (Task 13) changes that — every
		// /views, /views/{name}/promote and /views/{name}/rollback request
		// touches these tables through internal/control and internal/views
		// — so this build now has the same startup-time stake in them that
		// it has always had in 001-003: without this entry, a database
		// migrated only through 003 lets cmd/api start and serve /events
		// and /query successfully, and only fails, confusingly, the moment
		// something calls /views — "relation \"materialized_views\" does
		// not exist" from deep inside a driver error, naming nothing an
		// operator could act on. That is exactly the failure mode this
		// function exists to turn into a startup-time refusal naming the
		// migration to run; see this function's own doc comment.
		migration: "004_views.up.sql",
		needs:     "the materialized_views and view_output tables",
		probe: func(ctx context.Context, tx *sql.Tx) error {
			return tablesExist(ctx, tx, "materialized_views", "view_output")
		},
	},
}

// VerifySchema checks that the database supports everything this build
// needs, and fails naming the migration to run if it does not.
//
// It exists because the alternative is far worse than a startup error. A
// database built from 001 and 002 alone looks entirely healthy: the indexer
// starts, follows the chain and writes blocks and swaps for as long as
// nothing reorgs. The failure arrives later, when a reorg re-adopts an
// orphaned block and the 'restore' version row is rejected — and because a
// ReorgEvent is in flight by then, that failure latches a halt the operator
// cannot clear by restarting. What they would see is
// "reorg could not be persisted and cannot be replayed", which points at
// the chain, at the reorg logic, at anything except the actual answer:
// a migration was never run.
//
// So the check belongs at startup, before the process can reach steady
// state against a schema it will crash on later.
//
// Every probe runs inside one transaction that is always rolled back, so
// verifying changes nothing.
func VerifySchema(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: verify schema: begin: %w", err)
	}
	// Always discarded: the probes write in order to find out whether they
	// can, never to keep anything.
	defer tx.Rollback() //nolint:errcheck

	for _, req := range schemaRequirements {
		// Each probe gets its own savepoint. Without one, the first failure
		// aborts the whole transaction and every later probe would report a
		// misleading "current transaction is aborted" instead of its own
		// answer.
		if _, err := tx.ExecContext(ctx, "SAVEPOINT probe"); err != nil {
			return fmt.Errorf("store: verify schema: %w", err)
		}
		probeErr := req.probe(ctx, tx)
		if _, err := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT probe"); err != nil {
			return fmt.Errorf("store: verify schema: %w", err)
		}
		if probeErr != nil {
			return fmt.Errorf(
				"%w: this build needs %s, which migration %s provides. "+
					"Apply the pending migrations in order:\n"+
					"    psql \"$DATABASE_URL\" -v ON_ERROR_STOP=1 -f migrations/%s\n"+
					"(underlying probe failure: %v)",
				ErrSchemaOutOfDate, req.needs, req.migration, req.migration, probeErr)
		}
	}
	return nil
}

// tablesExist reports an error naming the first table that is missing.
func tablesExist(ctx context.Context, tx *sql.Tx, names ...string) error {
	var missing []string
	for _, name := range names {
		var exists bool
		if err := tx.QueryRowContext(ctx,
			"SELECT to_regclass($1) IS NOT NULL", name).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing table(s): %s", strings.Join(missing, ", "))
	}
	return nil
}
