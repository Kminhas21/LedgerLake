package store

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// swapEventsColumns returns the sorted column names swap_events currently
// has, read outside any transaction so it reflects committed state only.
// Tests use this to prove a rolled-back AddColumn left the table exactly
// as it found it — "assert the DB is unchanged" only means something if
// something actually re-reads the DB and compares, rather than trusting
// that ROLLBACK did what it says.
func swapEventsColumns(t *testing.T, s *Store) []string {
	t.Helper()
	rows, err := s.DB.QueryContext(context.Background(), `
		SELECT column_name FROM information_schema.columns
		WHERE table_name = 'swap_events' ORDER BY column_name`)
	require.NoError(t, err)
	defer rows.Close()

	var cols []string
	for rows.Next() {
		var c string
		require.NoError(t, rows.Scan(&c))
		cols = append(cols, c)
	}
	require.NoError(t, rows.Err())
	return cols
}

// commitLogCount returns how many rows commit_log currently holds,
// committed state only (same reasoning as swapEventsColumns).
func commitLogCount(t *testing.T, s *Store) int {
	t.Helper()
	var n int
	require.NoError(t, s.DB.QueryRowContext(context.Background(),
		"SELECT COUNT(*) FROM commit_log").Scan(&n))
	return n
}

// TestAddColumn_RecordsSchemaChange_ThenLeavesNoTrace is the brief's Step 1
// scenario (adapted per rulings 3 and 4): AddColumn widens swap_events and
// writes a 'schema_change' commit_log row, both observed from *inside* the
// transaction that made them — but the whole thing is rolled back rather
// than committed, and the test then re-reads the live database to prove it
// is byte-identical to what it was before the test ran. swap_events must
// never permanently gain a usd_value column just because a test exercised
// AddColumn.
func TestAddColumn_RecordsSchemaChange_ThenLeavesNoTrace(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	colsBefore := swapEventsColumns(t, s)
	logBefore := commitLogCount(t, s)

	tx, err := s.DB.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback() //nolint:errcheck // explicit rollback below; this is only a safety net

	version, added, err := s.AddColumn(ctx, tx, "swap_events", "usd_value", "NUMERIC")
	require.NoError(t, err)
	assert.True(t, added)
	assert.Greater(t, version, int64(0))

	// Observed inside the still-open transaction: Postgres's system
	// catalogs reflect uncommitted DDL to the transaction that issued it.
	var colCount int
	require.NoError(t, tx.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM information_schema.columns WHERE table_name='swap_events' AND column_name='usd_value'",
	).Scan(&colCount))
	assert.Equal(t, 1, colCount)

	var operation, tableName string
	require.NoError(t, tx.QueryRowContext(ctx,
		"SELECT operation, table_name FROM commit_log WHERE version_id = $1", version,
	).Scan(&operation, &tableName))
	assert.Equal(t, "schema_change", operation)
	assert.Equal(t, "swap_events", tableName)

	require.NoError(t, tx.Rollback())

	// Re-read the live database (a fresh query, not a cached value) and
	// diff against the snapshot taken before the test touched anything.
	colsAfter := swapEventsColumns(t, s)
	assert.Equal(t, colsBefore, colsAfter, "rollback must leave swap_events' columns exactly as they were")

	logAfter := commitLogCount(t, s)
	assert.Equal(t, logBefore, logAfter, "rollback must leave commit_log exactly as it was")
}

// TestAddColumn_SecondCallIsANoOp proves the idempotence ruling: calling
// AddColumn twice for the same column adds the column once and writes
// exactly one commit_log row, not two. Both calls run inside one
// transaction (rolled back at the end, per ruling 3) so the second call's
// existence check sees the first call's still-uncommitted ALTER.
//
// This would fail if the no-op guard in AddColumn were deleted: without
// it, the second call would run `ADD COLUMN IF NOT EXISTS` (a silent
// no-op at the DDL level) but still call RecordCommit unconditionally,
// producing two commit_log rows for one real change.
func TestAddColumn_SecondCallIsANoOp(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	tx, err := s.DB.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback() //nolint:errcheck

	v1, added1, err := s.AddColumn(ctx, tx, "swap_events", "usd_value", "NUMERIC")
	require.NoError(t, err)
	require.True(t, added1)
	require.Greater(t, v1, int64(0))

	v2, added2, err := s.AddColumn(ctx, tx, "swap_events", "usd_value", "NUMERIC")
	require.NoError(t, err)
	assert.False(t, added2, "the second call must report that nothing changed")
	assert.Zero(t, v2, "a no-op must not mint a version_id")

	var colCount int
	require.NoError(t, tx.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM information_schema.columns WHERE table_name='swap_events' AND column_name='usd_value'",
	).Scan(&colCount))
	assert.Equal(t, 1, colCount, "the column must exist exactly once, not be duplicated or rejected")

	var schemaChangeCount int
	require.NoError(t, tx.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM commit_log WHERE table_name='swap_events' AND operation='schema_change'",
	).Scan(&schemaChangeCount))
	assert.Equal(t, 1, schemaChangeCount, "one real schema change must produce exactly one commit_log row")

	require.NoError(t, tx.Rollback())
}

// TestAddColumn_RejectsInjectionInColType proves the fix for ruling 1: a
// colType string is refused, and — critically — refused *before* any DDL
// runs. A test that only checked the returned error would still pass if
// AddColumn executed "ADD COLUMN x NUMERIC; DROP TABLE swap_events" and
// merely reported the DROP's side effects as an error afterward, so this
// asserts on the table's actual state, not just on err.
func TestAddColumn_RejectsInjectionInColType(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	tx, err := s.DB.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback() //nolint:errcheck

	_, added, err := s.AddColumn(ctx, tx, "swap_events", "x", "NUMERIC; DROP TABLE swap_events")
	require.Error(t, err)
	assert.False(t, added)

	// The table must still exist and be queryable — proves DROP TABLE
	// never ran, not merely that an error was returned.
	var tableExists bool
	require.NoError(t, tx.QueryRowContext(ctx,
		"SELECT to_regclass('swap_events') IS NOT NULL").Scan(&tableExists))
	assert.True(t, tableExists, "swap_events must not have been dropped")

	// The column must not exist either — proves the ADD half never ran.
	var colCount int
	require.NoError(t, tx.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM information_schema.columns WHERE table_name='swap_events' AND column_name='x'",
	).Scan(&colCount))
	assert.Equal(t, 0, colCount)

	// No commit_log row was written for the refused call.
	var logCount int
	require.NoError(t, tx.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM commit_log").Scan(&logCount))
	assert.Equal(t, 0, logCount)
}

// TestAddColumn_RejectsUnsafeColumnIdentifiers proves isSafeIdent actually
// gates col (a quote and a hyphen — either could break out of the
// unquoted identifier position), and, as above, that no DDL ran.
func TestAddColumn_RejectsUnsafeColumnIdentifiers(t *testing.T) {
	cases := []struct {
		name string
		col  string
	}{
		{"quote", `usd_value" boolean; --`},
		{"hyphen", "usd-value"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := openTestStore(t)
			ctx := context.Background()

			tx, err := s.DB.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer tx.Rollback() //nolint:errcheck

			_, added, err := s.AddColumn(ctx, tx, "swap_events", tc.col, "NUMERIC")
			require.Error(t, err)
			assert.False(t, added)

			var colCount int
			require.NoError(t, tx.QueryRowContext(ctx,
				"SELECT COUNT(*) FROM information_schema.columns WHERE table_name='swap_events'",
			).Scan(&colCount))
			// swap_events has 17 columns per migrations 001-002; the exact
			// number matters less than proving nothing was added. Compare
			// against the pristine column set instead of a hardcoded count.
			baseline := swapEventsColumns(t, s)
			assert.Len(t, baseline, colCount, "no column may have been added by a rejected call")
		})
	}
}

// TestAddColumn_RejectsEmptyIdentifiers proves the empty-string edge case
// on both table and col is refused rather than silently building
// "ALTER TABLE  ADD COLUMN ..." or similar malformed-but-maybe-accepted SQL.
func TestAddColumn_RejectsEmptyIdentifiers(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	tx, err := s.DB.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback() //nolint:errcheck

	_, added, err := s.AddColumn(ctx, tx, "", "usd_value", "NUMERIC")
	require.Error(t, err)
	assert.False(t, added)

	_, added, err = s.AddColumn(ctx, tx, "swap_events", "", "NUMERIC")
	require.Error(t, err)
	assert.False(t, added)

	var logCount int
	require.NoError(t, tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM commit_log").Scan(&logCount))
	assert.Equal(t, 0, logCount)
}

// TestAddColumn_RejectsUnknownColType proves colType is checked against
// the allowlist, not merely against a character filter — "widget" contains
// no dangerous characters at all, so a naive isSafeIdent-style check on
// colType would let it through. It must still be refused because it is not
// one of the six permitted types, and, as with the other rejection tests,
// nothing must be added.
func TestAddColumn_RejectsUnknownColType(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	tx, err := s.DB.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback() //nolint:errcheck

	_, added, err := s.AddColumn(ctx, tx, "swap_events", "usd_value", "widget")
	require.Error(t, err)
	assert.False(t, added)

	var colCount int
	require.NoError(t, tx.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM information_schema.columns WHERE table_name='swap_events' AND column_name='usd_value'",
	).Scan(&colCount))
	assert.Equal(t, 0, colCount)
}

// TestAddColumn_AcceptsEachAllowedTypeCaseInsensitively proves the
// allowlist actually admits its documented members, matched
// case-insensitively, and that the canonical (uppercase) spelling — not
// whatever case the caller used — is what ends up in the catalog. That
// last part matters because AddColumn promises to emit its own looked-up
// string rather than the caller's, and "emits its own string" is only
// verifiable by checking what Postgres actually stored the type as.
func TestAddColumn_AcceptsEachAllowedTypeCaseInsensitively(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	tx, err := s.DB.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback() //nolint:errcheck

	cases := []struct {
		col        string
		inputType  string
		wantPgType string // Postgres's own name for the type in information_schema.columns.data_type
	}{
		{"c_numeric", "numeric", "numeric"},
		{"c_text", "Text", "text"},
		{"c_bigint", "BIGINT", "bigint"},
		{"c_int", "int", "integer"},
		{"c_boolean", "Boolean", "boolean"},
		{"c_ts", "timestamptz", "timestamp with time zone"},
	}
	for _, tc := range cases {
		version, added, err := s.AddColumn(ctx, tx, "swap_events", tc.col, tc.inputType)
		require.NoError(t, err, "colType %q must be accepted", tc.inputType)
		assert.True(t, added)
		assert.Greater(t, version, int64(0))

		var dataType string
		require.NoError(t, tx.QueryRowContext(ctx,
			"SELECT data_type FROM information_schema.columns WHERE table_name='swap_events' AND column_name=$1",
			tc.col).Scan(&dataType))
		assert.Equal(t, tc.wantPgType, dataType, "column %q", tc.col)
	}

	require.NoError(t, tx.Rollback())
}

// TestAddColumn_RejectsNotNullOrDefaultSmuggledInColType proves the
// nullable-only rule from ruling 1 is enforced by the allowlist, not by
// convention: a colType that tries to append constraint syntax onto an
// otherwise-legal type name is refused outright rather than partially
// honored.
func TestAddColumn_RejectsNotNullOrDefaultSmuggledInColType(t *testing.T) {
	cases := []string{
		"NUMERIC NOT NULL",
		"TEXT DEFAULT 'x'",
		"BIGINT REFERENCES blocks(block_number)",
	}
	for _, ct := range cases {
		t.Run(ct, func(t *testing.T) {
			s := openTestStore(t)
			ctx := context.Background()

			tx, err := s.DB.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer tx.Rollback() //nolint:errcheck

			_, added, err := s.AddColumn(ctx, tx, "swap_events", "x", ct)
			require.Error(t, err)
			assert.False(t, added)
		})
	}
}

// TestAddColumn_DoesNotBreakVerifySchema proves that after AddColumn has
// (transiently) widened swap_events, VerifySchema — the startup gate every
// other store test and the indexer itself depend on — still passes. It
// runs AddColumn and lets the transaction commit this time, specifically
// so VerifySchema is exercised against a database that has actually been
// altered, then drops the column in t.Cleanup so the database is restored
// once the test finishes (see ruling 3's "prefer rollback, but where you
// genuinely need a committed column, add and drop it in cleanup").
func TestAddColumn_DoesNotBreakVerifySchema(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	require.NoError(t, s.WithTx(ctx, func(tx *sql.Tx) error {
		_, _, err := s.AddColumn(ctx, tx, "swap_events", "usd_value", "NUMERIC")
		return err
	}))
	t.Cleanup(func() {
		_, err := s.DB.ExecContext(context.Background(),
			"ALTER TABLE swap_events DROP COLUMN IF EXISTS usd_value")
		if err != nil {
			t.Errorf("cleanup: dropping usd_value: %v", err)
		}
	})

	assert.NoError(t, VerifySchema(ctx, s.DB), "an added, unrelated column must not make VerifySchema fail")
}
