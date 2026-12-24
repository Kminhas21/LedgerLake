// Package testdb coordinates the live-database tests in this module.
//
// Every live-DB test starts by truncating swap_events, commit_log and
// blocks so it begins from a known-empty schema — and `go test ./...`
// builds one test binary per package and runs them *in parallel*, against
// the one database TEST_DATABASE_URL names. So `internal/chain` truncating
// between two statements of an `internal/store` test deletes rows that
// test just wrote, and vice versa. The failures that produces are real
// failures with nothing wrong in the code under test, and they move around
// between runs.
//
// Go already serializes the tests *within* a package. What is missing is
// serialization *across* packages, and the packages cannot see each other's
// mutexes because they are separate processes. So the coordination has to
// live somewhere both processes can reach: the database itself.
//
// Fixing it here rather than telling everyone to run `go test -p 1` is
// deliberate. A suite that is only correct when invoked with a special flag
// misleads every future task — the ordinary command has to be the correct
// one.
//
// For that to hold, each package must open the live database in exactly one
// helper, and that helper must Acquire. A test that opens its own
// connection bypasses the lock silently and becomes the template the next
// one is copied from, so the single entry point is the invariant here, not
// a convention.
package testdb

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// lockKey identifies this module's test lock. Postgres advisory locks share
// one instance-wide namespace keyed by a single int64, so the value only has
// to be unlikely to collide with another application's.
const lockKey int64 = 0x1e46e12a4e57 // "ledge12a-test"

// acquireTimeout bounds the wait so a leaked lock fails the suite loudly
// instead of hanging it. The whole suite runs in about ten seconds, so any
// wait near this bound means something is wrong rather than merely busy.
const acquireTimeout = 2 * time.Minute

// Acquire takes the module-wide test lock and returns the function that
// releases it. Hold it for the whole of a test that truncates or reads the
// shared tables.
//
// It refuses any database whose name does not end in _test, because every
// caller truncates tables next: call it before the first write.
//
// The lock is session-scoped, so it is taken on one dedicated connection
// pulled out of the pool rather than on the pool itself: a pooled query
// could run on any connection, and releasing from a different one than
// locked it does nothing. Releasing explicitly matters for the same reason
// — closing a *sql.Conn returns it to the pool with its session-level locks
// still held.
func Acquire(ctx context.Context, db *sql.DB) (func(), error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("testdb: connection for the shared test lock: %w", err)
	}

	var name string
	if err := conn.QueryRowContext(ctx, "SELECT current_database()").Scan(&name); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("testdb: reading the database name: %w", err)
	}
	if !strings.HasSuffix(name, "_test") {
		_ = conn.Close()
		return nil, fmt.Errorf("testdb: refusing database %q: live tests truncate its tables, so its name must end in _test. "+
			"Create one with `docker exec ledgerlake-postgres createdb -U ledger ledger_test`, migrate it with "+
			"`DATABASE_URL=postgres://ledger:ledger@localhost:5432/ledger_test?sslmode=disable ./scripts/migrate.sh`, "+
			"and point TEST_DATABASE_URL at the same URL", name)
	}

	waitCtx, cancel := context.WithTimeout(ctx, acquireTimeout)
	defer cancel()
	if _, err := conn.ExecContext(waitCtx, "SELECT pg_advisory_lock($1)", lockKey); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("testdb: waiting for the shared test lock: %w", err)
	}

	return func() {
		// Best effort: if the unlock fails the connection is closed anyway,
		// and Postgres releases session locks when a session ends.
		_, _ = conn.ExecContext(context.Background(), "SELECT pg_advisory_unlock($1)", lockKey)
		_ = conn.Close()
	}, nil
}
