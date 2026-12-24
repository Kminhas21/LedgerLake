package testdb_test

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"miniedge/blockchain/internal/testdb"
)

// The refusal is exercised against the server's "postgres" maintenance
// database, which every Postgres has and whose name lacks the _test suffix.
// Acquire only reads there.
func TestAcquire_RefusesDatabaseNotEndingInTest(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping live DB test")
	}
	cfg, err := pgx.ParseConfig(dsn)
	require.NoError(t, err)
	cfg.Database = "postgres"
	db := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { _ = db.Close() })

	release, err := testdb.Acquire(context.Background(), db)
	if release != nil {
		release()
	}
	require.Error(t, err)
	assert.Nil(t, release)
	assert.Contains(t, err.Error(), `"postgres"`)
	assert.Contains(t, err.Error(), "createdb")
	assert.Contains(t, err.Error(), "ledger_test")
}
