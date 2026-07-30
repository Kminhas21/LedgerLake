package api

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestHealth_ReturnsOKWithoutTouchingTheDatabase proves /health answers
// even against a server whose DB handle would fail any real query — the
// whole point of a liveness probe is to answer independently of whatever
// else might be broken.
func TestHealth_ReturnsOKWithoutTouchingTheDatabase(t *testing.T) {
	// A *sql.DB that opens lazily and has never been pinged is exactly what
	// this test needs: a DB handle that would error the instant a handler
	// tried to use it, proving Health never does.
	s := NewServer(nil, nil)

	rec := doRequest(s, http.MethodGet, "/health", nil)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "application/json; charset=utf-8", rec.Header().Get("Content-Type"))

	var body map[string]string
	decodeBody(t, rec, &body)
	assert.Equal(t, "ok", body["status"])
}

// TestUnknownRoute_Returns404 pins that this router does not silently
// fall through to a default handler for a path nothing here registers.
func TestUnknownRoute_Returns404(t *testing.T) {
	s := NewServer(nil, nil)
	rec := doRequest(s, http.MethodGet, "/no/such/route", nil)
	assert.Equal(t, http.StatusNotFound, rec.Code)
}

// TestWrongMethod_Returns405 proves the router enforces which HTTP method
// each route accepts — POSTing to a GET-only route (or vice versa) must
// not silently succeed as if the method didn't matter.
func TestWrongMethod_Returns405(t *testing.T) {
	s := NewServer(nil, nil)
	rec := doRequest(s, http.MethodPost, "/events", nil)
	assert.Equal(t, http.StatusMethodNotAllowed, rec.Code)
}
