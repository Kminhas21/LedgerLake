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

// retryMaxAttempts bounds how many times a SINGLE retrier.do call will call
// fn before giving up and returning the last (still-retryable) error to its
// caller, instead of retrying for as long as ctx allows.
//
// This exists because of a blind spot the first version of this file had:
// with no attempt limit, one persistently-failing call (a real provider
// outage, not a self-clearing rate-limit blip) would hold Client.BlockByNumber
// / .Logs / etc. -- and therefore Ingestor.processBlock, which calls them
// synchronously -- blocked for the ENTIRE outage. During that window
// nothing else in the ingestor runs: IngestionLag and ConsecutiveFailures
// (internal/metrics) are only written from processBlock's own return path,
// so they stay frozen at whatever they read before the call, and runOnce
// never gets to log its per-head ERROR line, because processBlock never
// returns. The exact regression: before backoff existed, a persistent
// failure was noisy (one ERROR per head) but observable; an earlier version
// of backoff made the identical failure silent and metrics-healthy-looking
// for the outage's whole duration -- worse than what this task replaced.
//
// Bounding attempts fixes it by forcing processBlock to return periodically
// regardless of whether the underlying failure has cleared, which is what
// lets the existing per-call metric/log machinery do its job: each bounded
// attempt-burst still absorbs an ordinary rate-limit blip via real backoff
// (see retryBaseDelay/retryMaxDelay), and a failure that outlasts the
// budget surfaces to the caller instead of being retried in silence. The
// next head's processBlock call starts a fresh budget and tries again --
// across a sustained outage this looks like a bounded burst of retries
// roughly once per arriving head, not one unbroken retry loop.
const retryMaxAttempts = 5

// rpcAttemptTimeout bounds one RPC attempt: an HTTP call, the websocket dial,
// or eth_subscribe. Without it a node that stops answering blocks ingestion
// forever while every metric keeps its last healthy-looking value.
const rpcAttemptTimeout = 15 * time.Second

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
	maxAttempts int
	// attemptTimeout bounds each call of fn, so a node that never answers
	// cannot block the caller.
	attemptTimeout time.Duration
	jitter         func(time.Duration) time.Duration
	sleep          func(ctx context.Context, d time.Duration) error
}

// newRetrier builds a retrier with production defaults.
func newRetrier() retrier {
	return retrier{base: retryBaseDelay, capAt: retryMaxDelay, maxAttempts: retryMaxAttempts, attemptTimeout: rpcAttemptTimeout, jitter: fullJitter, sleep: ctxSleep}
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
	if r.maxAttempts <= 0 {
		r.maxAttempts = retryMaxAttempts
	}
	if r.attemptTimeout <= 0 {
		r.attemptTimeout = rpcAttemptTimeout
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
// long as fn's error is retryable (isRetryableRPCError, or the attempt
// outlived attemptTimeout while ctx did not), ctx allows, AND
// the attempt budget (maxAttempts) is not exhausted. A non-retryable
// error, or a success, returns immediately -- retrying something backoff
// cannot fix would turn a permanent failure into a loop that never
// terminates, which is the inverse of this function's job.
//
// The budget is what makes this safe to call from inside
// Ingestor.processBlock: without one, a single call whose failure never
// self-clears (a real provider outage, a revoked key) would block the
// caller for the outage's entire duration -- see retryMaxAttempts's doc
// comment for the exact blind spot that created (metrics and per-head
// logging both go silent because the caller they're written from never
// gets to return). Exhausting the budget still returns an error, wrapped
// to say so, rather than pretending to succeed; the caller decides what to
// do with it exactly as it would with any other retryable-but-now-given-up
// failure. A fresh call (the next head, the next backfill iteration) gets
// its own fresh budget and its own fresh backoff sequence starting at
// attempt 0 -- so a sustained outage is retried in bounded bursts roughly
// once per caller invocation, not one unbroken loop.
func (r retrier) do(ctx context.Context, fn func(context.Context) error) error {
	r = r.effective()
	var err error
	for attempt := 0; attempt < r.maxAttempts; attempt++ {
		attemptCtx, cancel := context.WithTimeout(ctx, r.attemptTimeout)
		err = fn(attemptCtx)
		timedOut := errors.Is(attemptCtx.Err(), context.DeadlineExceeded)
		cancel()
		if err == nil || (!timedOut && !isRetryableRPCError(err)) {
			return err
		}
		if ctx.Err() != nil {
			return err
		}
		if attempt == r.maxAttempts-1 {
			// Budget exhausted on this very attempt: no point computing or
			// sleeping a delay nothing will use.
			break
		}
		delay := r.jitter(backoffDelay(attempt, r.base, r.capAt))
		if serr := r.sleep(ctx, delay); serr != nil {
			return fmt.Errorf("chain: retry: %w (last attempt failed: %v)", serr, err)
		}
	}
	return fmt.Errorf("chain: retry: gave up after %d attempts, still retryable: %w", r.maxAttempts, err)
}
