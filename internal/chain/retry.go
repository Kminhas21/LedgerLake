package chain

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"time"

	"github.com/ethereum/go-ethereum/rpc"
)

// retryBaseDelay is the first backoff delay after a retryable RPC failure
// (HTTP 429 or 5xx -- see isRetryableRPCError). Doubled on every subsequent
// attempt, up to retryMaxDelay.
const retryBaseDelay = 250 * time.Millisecond

// retryMaxDelay caps the backoff ceiling. Without a cap, a provider that
// stays rate-limited for hours would eventually be retried once an hour,
// which is no longer "backing off", it is "gave up in slow motion" -- a
// bounded ceiling keeps retries frequent enough that ingestion actually
// resumes promptly once the provider's limit clears, while still being far
// enough apart (relative to retryBaseDelay) to stop being the thing keeping
// the limit tripped.
const retryMaxDelay = 30 * time.Second

// isRetryableRPCError reports whether err is worth retrying: an HTTP 429
// (rate limited) or 5xx (provider-side failure) response. Both are
// conditions on the RPC PROVIDER's side, not the request's -- retrying a
// 429 immediately makes it worse (the exact 2026-08-12 production
// incident: a 429 retried on every new head, roughly every two seconds,
// forever, which is a thundering herd that guarantees the limit never
// clears) and retrying a 5xx promptly does nothing, since the backend that
// failed hasn't had time to recover. Anything else -- a malformed request,
// a not-found result, a context cancellation -- is a caller or protocol
// problem retrying cannot fix, so it is deliberately excluded: retrying a
// permanent error forever is how a real defect becomes an infinite loop
// instead of a clear failure.
//
// go-ethereum's ethclient gives callers no typed way to ask "was this a
// 429" -- ChainID/HeaderByNumber/FilterLogs/HeaderByHash all just return a
// plain `error`. What DOES carry the status code is rpc.HTTPError, the
// concrete (non-pointer) type the underlying *rpc.Client's HTTP transport
// returns whenever the response status isn't 2xx (go-ethereum's
// rpc/http.go, doRequest) and passes back through CallContext unwrapped.
// errors.As is what finds it -- the same errors.Is/errors.As-over-message-
// matching discipline reorg.go's sentinels (ErrChainGap, ErrFetchBlock,
// ErrNoCommonAncestor, ErrStaleBlock) already use, applied here to an error
// type the library defines rather than one this package does.
func isRetryableRPCError(err error) bool {
	if err == nil {
		return false
	}
	var httpErr rpc.HTTPError
	if errors.As(err, &httpErr) {
		return httpErr.StatusCode == 429 || httpErr.StatusCode >= 500
	}
	return false
}

// backoffDelay returns the pre-jitter exponential backoff ceiling for a
// zero-based attempt number: base, 2*base, 4*base, ..., capped at capAt.
//
// It is a pure function, deliberately factored out of retrier.do, so its
// growth can be asserted directly in a test without also exercising jitter
// or an actual sleep -- see TestBackoffDelay_DoublesThenCaps.
func backoffDelay(attempt int, base, capAt time.Duration) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	if base <= 0 {
		return 0
	}
	d := base
	for i := 0; i < attempt && d < capAt; i++ {
		d *= 2
	}
	if d > capAt || d <= 0 { // d <= 0 catches an overflowed doubling
		d = capAt
	}
	return d
}

// fullJitter draws uniformly from (0, d]. Full jitter -- not no jitter, and
// not a fixed fraction of d -- is what actually breaks a thundering herd:
// with no jitter every failed caller retries on the same wall-clock
// schedule and re-collides with the provider's rate limit on every single
// attempt, which is exactly the shape of the 2026-08-12 incident (every ~2s,
// in lockstep with Base's block cadence).
func fullJitter(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return time.Duration(rand.Int63n(int64(d))) + 1
}

// ctxSleep sleeps for d, or returns ctx.Err() the instant ctx is cancelled,
// whichever happens first. This is what makes a backoff sleep -- not just
// the retry loop that calls it -- respect shutdown: a plain time.Sleep(d)
// would hold SIGTERM's context.Cancel hostage for up to d, which for
// retryMaxDelay is 30 seconds real operators would notice.
func ctxSleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// retrier bundles the backoff parameters retrier.do uses. The func fields
// are seams -- tests substitute a spy sleep and an identity jitter to
// assert exact, deterministic delays instead of waiting out real ones or
// fighting randomness; production always goes through newRetrier.
type retrier struct {
	base, capAt time.Duration
	jitter      func(time.Duration) time.Duration
	sleep       func(ctx context.Context, d time.Duration) error
}

// newRetrier builds a retrier with production defaults.
func newRetrier() retrier {
	return retrier{base: retryBaseDelay, capAt: retryMaxDelay, jitter: fullJitter, sleep: ctxSleep}
}

// effective fills in production defaults for any zero-value field, so a
// bare retrier{} (a *Client built as &Client{} rather than through New --
// see client_test.go's TestBlockByTag_RejectsUnknownTag, which does exactly
// that) never panics on a nil func field or stalls on a zero delay. Mirrors
// reorg.go's ReorgDetector.perFetchTimeout, the same defensive pattern for
// the same reason.
func (r retrier) effective() retrier {
	if r.base <= 0 {
		r.base = retryBaseDelay
	}
	if r.capAt <= 0 {
		r.capAt = retryMaxDelay
	}
	if r.jitter == nil {
		r.jitter = fullJitter
	}
	if r.sleep == nil {
		r.sleep = ctxSleep
	}
	return r
}

// do calls fn, retrying with exponential backoff and full jitter for as
// long as fn's error is retryable (isRetryableRPCError) and ctx allows. A
// non-retryable error, or a success, returns immediately -- retrying
// something backoff cannot fix would turn a permanent failure into a loop
// that never terminates, which is the inverse of this function's job.
//
// The retry has no attempt limit: it keeps trying, at the capped delay,
// for as long as ctx stays alive. That is deliberate -- a rate limit is
// recoverable the moment the provider's window resets, and giving up after
// N attempts would just reproduce the "logged and never revisited" half of
// the 2026-08-12 incident one layer up. What bounds it is the caller's own
// context: cancel ctx (SIGTERM, a request deadline) and do returns on the
// next ctxSleep or fn call, not after riding out whatever delay it was
// mid-sleep on.
func (r retrier) do(ctx context.Context, fn func() error) error {
	r = r.effective()
	for attempt := 0; ; attempt++ {
		err := fn()
		if err == nil || !isRetryableRPCError(err) {
			return err
		}
		if ctx.Err() != nil {
			return err
		}
		delay := r.jitter(backoffDelay(attempt, r.base, r.capAt))
		if serr := r.sleep(ctx, delay); serr != nil {
			return fmt.Errorf("chain: retry: %w (last attempt failed: %v)", serr, err)
		}
	}
}
