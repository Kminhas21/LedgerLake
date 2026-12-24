package store

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestVerifySchema_AcceptsAFullyMigratedDatabase is the baseline: against
// the schema the migrations produce, startup proceeds.
func TestVerifySchema_AcceptsAFullyMigratedDatabase(t *testing.T) {
	s := openTestStore(t)
	assert.NoError(t, VerifySchema(context.Background(), s.DB))
}

// TestVerifySchema_ChangesNothing proves verifying is free of side effects.
// Every probe works by attempting the real write, so the only thing keeping
// it harmless is the rollback — and a probe row left behind in commit_log
// would be a permanent, fabricated entry in the version history.
func TestVerifySchema_ChangesNothing(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	seedChain(t, s, 1, 3)

	before := map[string]int{}
	for _, table := range []string{"commit_log", "swap_events", "blocks"} {
		before[table] = countTable(t, s, table)
	}

	require.NoError(t, VerifySchema(ctx, s.DB))
	require.NoError(t, VerifySchema(ctx, s.DB), "verifying twice must also be free")

	for table, n := range before {
		assert.Equal(t, n, countTable(t, s, table), "%s must be untouched by the probe", table)
	}
	assert.Equal(t, 0, countTable(t, s, "commit_log WHERE version_id < 0"),
		"no probe row may survive")
}

// TestVerifySchema_RefusesAnUnmigratedDatabase is the one that matters.
//
// It reproduces exactly what a database built from 001 and 002 alone looks
// like — the narrow CHECK that migration 003 widens — and proves startup
// stops there, naming the migration. Without this the schema gap stays
// invisible until the first reorg that re-adopts an orphaned block, which
// fails while a ReorgEvent is in flight and therefore latches a halt no
// restart can clear, under a message about reorg persistence that names
// nothing an operator could act on.
func TestVerifySchema_RefusesAnUnmigratedDatabase(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	// Roll the schema back to its pre-003 shape for the duration of the
	// test, exactly as migrations/003_commit_log_restore.down.sql does.
	narrowCommitLogOperation(t, s)
	t.Cleanup(func() { widenCommitLogOperation(t, s) })

	err := VerifySchema(ctx, s.DB)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrSchemaOutOfDate,
		"callers must be able to tell a stale schema from an unreachable database")
	assert.Contains(t, err.Error(), "003_commit_log_restore.up.sql",
		"the error must name the migration to run, which is the whole point")
	assert.Contains(t, err.Error(), "psql", "and how to run it")
}

// TestVerifySchema_RefusesARenamedConstraintThatStillBlocksRestore covers
// the case a catalog lookup would pass and the code would not.
//
// Migration 003 drops one constraint by its auto-generated name. If the
// original was renamed, or a second CHECK on the column exists, the drop
// silently skips it and the add succeeds — so the catalog shows a
// constraint permitting 'restore' while a write is still rejected by the
// other one. Probing with the real INSERT is what makes the check answer
// the question the code will actually ask.
func TestVerifySchema_RefusesARenamedConstraintThatStillBlocksRestore(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	// The widened constraint is present *and* an older, narrower one
	// survives under a different name.
	_, err := s.DB.ExecContext(ctx, `
		ALTER TABLE commit_log ADD CONSTRAINT commit_log_operation_legacy
		  CHECK (operation IN ('append', 'rollback', 'schema_change'))`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := s.DB.ExecContext(context.Background(),
			"ALTER TABLE commit_log DROP CONSTRAINT IF EXISTS commit_log_operation_legacy")
		require.NoError(t, err)
	})

	err = VerifySchema(ctx, s.DB)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrSchemaOutOfDate)
	assert.Contains(t, err.Error(), "003_commit_log_restore.up.sql")
}

// TestVerifySchema_ReportsTheEarliestMissingMigration proves the checks are
// ordered, so an operator is told to run 001 rather than being sent to a
// later migration that could not apply anyway.
func TestVerifySchema_ReportsTheEarliestMissingMigration(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	_, err := s.DB.ExecContext(ctx, "ALTER TABLE swap_events RENAME TO swap_events_hidden")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := s.DB.ExecContext(context.Background(),
			"ALTER TABLE IF EXISTS swap_events_hidden RENAME TO swap_events")
		require.NoError(t, err)
	})

	err = VerifySchema(ctx, s.DB)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrSchemaOutOfDate)
	assert.Contains(t, err.Error(), "001_init.up.sql")
	assert.NotContains(t, err.Error(), "003_commit_log_restore.up.sql",
		"the first gap is the one to report")
}

// TestVerifySchema_RefusesADatabaseMissingMigration004 is the direct test
// for the gap Task 13 closes: a database built through 003 alone (the
// shape every earlier task's tests run against, since none of them touch
// materialized_views or view_output) must fail VerifySchema naming 004,
// not start cleanly and only fail later, mid-request, inside cmd/api.
func TestVerifySchema_RefusesADatabaseMissingMigration004(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()

	_, err := s.DB.ExecContext(ctx, "ALTER TABLE materialized_views RENAME TO materialized_views_hidden")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := s.DB.ExecContext(context.Background(),
			"ALTER TABLE IF EXISTS materialized_views_hidden RENAME TO materialized_views")
		require.NoError(t, err)
	})

	err = VerifySchema(ctx, s.DB)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrSchemaOutOfDate)
	assert.Contains(t, err.Error(), "004_views.up.sql")
	assert.NotContains(t, err.Error(), "001_init.up.sql",
		"001-003 are satisfied here; only the 004 gap should be reported")
}

// narrowCommitLogOperation and widenCommitLogOperation move
// commit_log.operation between its pre-003 and post-003 shapes, mirroring
// the two migration files.
func narrowCommitLogOperation(t *testing.T, s *Store) {
	t.Helper()
	_, err := s.DB.ExecContext(context.Background(), `
		ALTER TABLE commit_log DROP CONSTRAINT IF EXISTS commit_log_operation_check;
		ALTER TABLE commit_log ADD CONSTRAINT commit_log_operation_check
		  CHECK (operation IN ('append', 'rollback', 'schema_change'))`)
	require.NoError(t, err)
}

func widenCommitLogOperation(t *testing.T, s *Store) {
	t.Helper()
	_, err := s.DB.ExecContext(context.Background(), `
		ALTER TABLE commit_log DROP CONSTRAINT IF EXISTS commit_log_operation_check;
		ALTER TABLE commit_log ADD CONSTRAINT commit_log_operation_check
		  CHECK (operation IN ('append', 'rollback', 'restore', 'schema_change'))`)
	require.NoError(t, err)
}

func countTable(t *testing.T, s *Store, table string) int {
	t.Helper()
	var n int
	require.NoError(t, s.DB.QueryRowContext(context.Background(),
		"SELECT count(*) FROM "+table).Scan(&n))
	return n
}

func execMigration(t *testing.T, s *Store, name string) error {
	t.Helper()
	sqlText, err := os.ReadFile("../../migrations/" + name)
	require.NoError(t, err)
	// One dedicated connection: a failed script leaves its BEGIN open, and the
	// ROLLBACK must reach that same session.
	conn, err := s.DB.Conn(context.Background())
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.ExecContext(context.Background(), string(sqlText))
	if err != nil {
		_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
	}
	return err
}

func promotionIndexes(t *testing.T, s *Store) []string {
	t.Helper()
	rows, err := s.DB.QueryContext(context.Background(), `
		SELECT indexdef FROM pg_indexes
		WHERE indexname IN ('idx_blocks_unfinalized', 'idx_swap_events_unfinalized')
		ORDER BY indexname`)
	require.NoError(t, err)
	defer rows.Close()
	var defs []string
	for rows.Next() {
		var def string
		require.NoError(t, rows.Scan(&def))
		defs = append(defs, def)
	}
	require.NoError(t, rows.Err())
	return defs
}

func TestMigration005_IsReversibleAndReRunnable(t *testing.T) {
	s := openTestStore(t)
	t.Cleanup(func() { require.NoError(t, execMigration(t, s, "005_unfinalized_indexes.up.sql")) })

	for range 2 {
		require.NoError(t, execMigration(t, s, "005_unfinalized_indexes.down.sql"))
		assert.Empty(t, promotionIndexes(t, s))
	}
	for range 2 {
		require.NoError(t, execMigration(t, s, "005_unfinalized_indexes.up.sql"))
		assert.Equal(t, []string{
			"CREATE INDEX idx_blocks_unfinalized ON public.blocks USING btree (block_number) WHERE (confidence <> 'finalized'::text)",
			"CREATE INDEX idx_swap_events_unfinalized ON public.swap_events USING btree (block_number) WHERE (confidence <> 'finalized'::text)",
		}, promotionIndexes(t, s))
	}
}

// IF NOT EXISTS skips a same-named index of another shape; the postcondition
// must not let that pass as migrated.
func TestMigration005_PostconditionRejectsAWrongShapedIndex(t *testing.T) {
	s := openTestStore(t)
	t.Cleanup(func() {
		require.NoError(t, execMigration(t, s, "005_unfinalized_indexes.down.sql"))
		require.NoError(t, execMigration(t, s, "005_unfinalized_indexes.up.sql"))
	})
	for _, create := range []string{
		"CREATE INDEX idx_swap_events_unfinalized ON swap_events(block_number)",
		// Right columns and predicate, but it would reject a second swap in a block.
		"CREATE UNIQUE INDEX idx_swap_events_unfinalized ON swap_events(block_number) WHERE confidence <> 'finalized'",
	} {
		require.NoError(t, execMigration(t, s, "005_unfinalized_indexes.down.sql"))
		_, err := s.DB.ExecContext(context.Background(), create)
		require.NoError(t, err)

		err = execMigration(t, s, "005_unfinalized_indexes.up.sql")
		assert.ErrorContains(t, err, "migration 005 did not take effect", create)
	}
}

// A reorg writes swap_events and then blocks in one transaction. Applying 005
// meanwhile must make one side wait, never deadlock: a deadlock aborts the
// reorg and halts the indexer.
func TestMigration005_DoesNotDeadlockAReorgInFlight(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	require.NoError(t, execMigration(t, s, "005_unfinalized_indexes.down.sql"))
	t.Cleanup(func() { require.NoError(t, execMigration(t, s, "005_unfinalized_indexes.up.sql")) })

	reorg, err := s.DB.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = reorg.Rollback() }()
	_, err = reorg.ExecContext(ctx, "UPDATE swap_events SET status = status WHERE false")
	require.NoError(t, err)

	migrated := make(chan error, 1)
	go func() { migrated <- execMigration(t, s, "005_unfinalized_indexes.up.sql") }()
	require.Eventually(t, func() bool {
		var waiting bool
		err := s.DB.QueryRowContext(ctx,
			"SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted AND relation = 'swap_events'::regclass)").Scan(&waiting)
		return err == nil && waiting
	}, 5*time.Second, 10*time.Millisecond, "the migration never reached swap_events")

	_, err = reorg.ExecContext(ctx, "DELETE FROM blocks WHERE false")
	require.NoError(t, err)
	require.NoError(t, reorg.Commit())
	require.NoError(t, <-migrated)
}
