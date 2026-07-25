package store

import (
	"context"
	"database/sql"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOpen_RequiresDSN(t *testing.T) {
	_, err := Open(context.Background(), "")
	assert.Error(t, err)
}

func TestOpen_Succeeds(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping live DB test")
	}
	s, err := Open(context.Background(), dsn)
	require.NoError(t, err)
	require.NotNil(t, s)
	defer s.Close()

	err = s.WithTx(context.Background(), func(tx *sql.Tx) error { return nil })
	assert.NoError(t, err)
}
