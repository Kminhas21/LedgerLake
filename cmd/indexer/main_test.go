package main

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// TestAwaitMetricsBind_ReportsAnErrorThatArrivesWithinGrace is the direct
// test for Finding 2 of this task's fix round: a bind failure delivered on
// errCh promptly must be surfaced (failed=true, the exact error) rather
// than sitting unread — which is what run() did before this fix, since
// nothing read metricsErrCh until ix.Run returned, which for a healthy
// indexer is the entire process lifetime.
func TestAwaitMetricsBind_ReportsAnErrorThatArrivesWithinGrace(t *testing.T) {
	errCh := make(chan error, 1)
	wantErr := errors.New("listen tcp :9100: bind: address already in use")
	errCh <- wantErr

	err, failed := awaitMetricsBind(errCh, 200*time.Millisecond)

	assert.True(t, failed, "an error already sitting on the channel must be reported as a failure")
	assert.Equal(t, wantErr, err)
}

// TestAwaitMetricsBind_QuietChannelIsNotAFailure proves the other half:
// when the listener has not reported anything by the end of the grace
// window (the ordinary case — it bound and is now blocked serving
// requests), awaitMetricsBind must not treat silence as failure, and must
// not block past the grace window waiting for a value that a healthy
// listener will never send until shutdown.
func TestAwaitMetricsBind_QuietChannelIsNotAFailure(t *testing.T) {
	errCh := make(chan error, 1)

	start := time.Now()
	err, failed := awaitMetricsBind(errCh, 50*time.Millisecond)
	elapsed := time.Since(start)

	assert.False(t, failed, "no error within the grace window must not be reported as a failure")
	assert.NoError(t, err)
	assert.GreaterOrEqualf(t, elapsed, 50*time.Millisecond, "must actually wait out the grace window, not return instantly")
	assert.Lessf(t, elapsed, 2*time.Second, "must not block indefinitely once the grace window has elapsed")
}

// TestAwaitMetricsBind_DelayedErrorWithinGraceIsStillCaught proves the
// window is a genuine wait, not just a check of whatever already happens
// to be buffered at the moment of the call — a bind failure that takes a
// few milliseconds to surface (a real goroutine scheduling delay, not an
// instant channel send) must still be caught within the grace period.
func TestAwaitMetricsBind_DelayedErrorWithinGraceIsStillCaught(t *testing.T) {
	errCh := make(chan error, 1)
	wantErr := errors.New("listen tcp: address :99999999: invalid port")
	go func() {
		time.Sleep(20 * time.Millisecond)
		errCh <- wantErr
	}()

	err, failed := awaitMetricsBind(errCh, 500*time.Millisecond)

	assert.True(t, failed)
	assert.Equal(t, wantErr, err)
}
