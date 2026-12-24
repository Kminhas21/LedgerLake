package store

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOpen_RequiresDSN(t *testing.T) {
	_, err := Open(context.Background(), "")
	assert.Error(t, err)
}

// TestOpen_Succeeds goes through openTestStore like every other live-DB
// test in this package, even though it is testing Open itself and touches
// none of the shared tables.
//
// Opening it by hand would work today. The reason not to is that
// "openTestStore is the only place this package opens the database" is what
// makes the cross-package lock unavoidable rather than merely available —
// and a single exception is all it takes for the next test to be written
// from this one as the template. openTestStore calls Open, so the thing
// under test is still exercised.
func TestOpen_Succeeds(t *testing.T) {
	s := openTestStore(t)
	require.NotNil(t, s)

	err := s.WithTx(context.Background(), func(tx *sql.Tx) error { return nil })
	assert.NoError(t, err)
}

// Both binaries get their pool from Open, and database/sql's default is
// unlimited: an API burst could take every server slot from the indexer.
func TestOpen_BoundsTheConnectionPool(t *testing.T) {
	s := openTestStore(t)
	assert.Equal(t, 10, s.DB.Stats().MaxOpenConnections)
}
