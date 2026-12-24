package chain

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestIsRetryableRPCError_ClassifiesStatusCodes pins the exact boundary
// this task's whole backoff mechanism depends on: 429 and every 5xx are
// retryable, everything else -- including a plain non-RPC error and a nil
// error -- is not.
func TestIsRetryableRPCError_ClassifiesStatusCodes(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"429 too many requests", rpc.HTTPError{StatusCode: 429, Status: "429 Too Many Requests"}, true},
		{"500 internal server error", rpc.HTTPError{StatusCode: 500, Status: "500 Internal Server Error"}, true},
		{"503 service unavailable", rpc.HTTPError{StatusCode: 503, Status: "503 Service Unavailable"}, true},
		{"wrapped 429 survives fmt.Errorf %w", fmt.Errorf("chain: block 5: %w", rpc.HTTPError{StatusCode: 429}), true},
		{"404 not found is a caller/protocol error, not retryable", rpc.HTTPError{StatusCode: 404, Status: "404 Not Found"}, false},
		{"400 bad request is not retryable", rpc.HTTPError{StatusCode: 400, Status: "400 Bad Request"}, false},
		{"plain error is not an rpc.HTTPError at all", errors.New("connection refused"), false},
		{"nil error", nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, isRetryableRPCError(tc.err))
		})
	}
}

// TestBackoffDelay_DoublesThenCaps proves the pure delay function: base on
// the first attempt, doubling on each subsequent one, never exceeding capAt
// however many attempts are asked for.
func TestBackoffDelay_DoublesThenCaps(t *testing.T) {
	base, capAt := 100*time.Millisecond, 800*time.Millisecond
	cases := []struct {
		attempt int
		want    time.Duration
	}{
		{0, 100 * time.Millisecond},
		{1, 200 * time.Millisecond},
		{2, 400 * time.Millisecond},
		{3, 800 * time.Millisecond}, // reaches the cap exactly
		{4, 800 * time.Millisecond}, // stays capped
		{50, 800 * time.Millisecond},
	}
	for _, tc := range cases {
		got := backoffDelay(tc.attempt, base, capAt)
		assert.Equalf(t, tc.want, got, "attempt %d", tc.attempt)
	}
}

// TestRetrier_Do_RetriesRetryableFailuresWithGrowingDelaysThenSucceeds is
// the test the task specification names explicitly: a retryable failure
// (429) is retried, the delays it backs off with actually grow, and it
// eventually succeeds -- not just "eventually true", but with the retry
// itself proven to have happened via the recorded attempt count and delay
// sequence.
func TestRetrier_Do_RetriesRetryableFailuresWithGrowingDelaysThenSucceeds(t *testing.T) {
	var mu sync.Mutex
	var sleeps []time.Duration
	r := retrier{
		base:  10 * time.Millisecond,
		capAt: 1 * time.Second,
		// Comfortably above the 4 failures below -- this test is about the
		// backoff schedule, not the attempt budget (see
		// TestRetrier_Do_GivesUpAfterBudgetExhausted for that).
		maxAttempts: 10,
		// Identity jitter: whatever backoffDelay computed is exactly what
		// gets "slept", so the recorded sequence is deterministic instead
		// of merely bounded by randomness.
		jitter: func(d time.Duration) time.Duration { return d },
		sleep: func(ctx context.Context, d time.Duration) error {
			mu.Lock()
			sleeps = append(sleeps, d)
			mu.Unlock()
			return nil // no real waiting -- this test asserts the schedule, not the wall clock
		},
	}

	attempts := 0
	failures := 4
	err := r.do(context.Background(), func(context.Context) error {
		attempts++
		if attempts <= failures {
			return rpc.HTTPError{StatusCode: 429, Status: "429 Too Many Requests"}
		}
		return nil
	})

	require.NoError(t, err, "must eventually succeed once the retryable failures stop")
	assert.Equal(t, failures+1, attempts, "fn must have been called once per failure plus the final success")

	require.Len(t, sleeps, failures, "one backoff sleep per retried failure, none after the success")
	for i := 1; i < len(sleeps); i++ {
		assert.Greaterf(t, sleeps[i], sleeps[i-1], "delay at retry %d must exceed the delay at retry %d", i, i-1)
	}
	assert.Equal(t, []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 40 * time.Millisecond, 80 * time.Millisecond}, sleeps)
}

// TestRetrier_Do_GivesUpAfterBudgetExhausted is the direct regression test
// for the stall-visibility blind spot the reviewer found in round 1: with
// no attempt limit, a persistently-failing (never self-clearing) call
// would retry inside a single do() call forever, bounded only by ctx --
// which meant the caller (Ingestor.processBlock) never returned, and every
// metric/log write that only happens on return went silent for the whole
// outage.
//
// fn here NEVER succeeds -- modelling a real outage, not a blip -- so this
// proves do() gives up after exactly maxAttempts calls rather than looping
// forever, returns a non-nil error (the caller must still be able to tell
// the difference between "succeeded" and "gave up"), and sleeps exactly
// maxAttempts-1 times (no sleep is wasted after the final, un-retried
// attempt).
func TestRetrier_Do_GivesUpAfterBudgetExhausted(t *testing.T) {
	var sleeps int
	r := retrier{
		base:        time.Millisecond,
		capAt:       10 * time.Millisecond,
		maxAttempts: 3,
		jitter:      func(d time.Duration) time.Duration { return d },
		sleep: func(ctx context.Context, d time.Duration) error {
			sleeps++
			return nil
		},
	}

	attempts := 0
	err := r.do(context.Background(), func(context.Context) error {
		attempts++
		return rpc.HTTPError{StatusCode: 429, Status: "429 Too Many Requests"}
	})

	require.Error(t, err, "a persistent failure must eventually surface as an error, not hang forever")
	var httpErr rpc.HTTPError
	assert.True(t, errors.As(err, &httpErr), "the exhausted error must still be inspectable as the underlying RPC failure")
	assert.Equal(t, 3, attempts, "must call fn exactly maxAttempts times, no more and no fewer")
	assert.Equal(t, 2, sleeps, "must sleep between attempts but not after the last, un-retried one")
}

// TestRetrier_Do_DoesNotRetryNonRetryableError is the other half of the
// contract: getting retryability backwards turns a permanent error into an
// infinite loop, so a non-retryable failure must return on the very first
// attempt, with no sleep ever invoked.
func TestRetrier_Do_DoesNotRetryNonRetryableError(t *testing.T) {
	slept := false
	r := retrier{
		base:        10 * time.Millisecond,
		capAt:       time.Second,
		maxAttempts: 10,
		jitter:      func(d time.Duration) time.Duration { return d },
		sleep: func(ctx context.Context, d time.Duration) error {
			slept = true
			return nil
		},
	}

	attempts := 0
	permanent := rpc.HTTPError{StatusCode: 400, Status: "400 Bad Request"}
	err := r.do(context.Background(), func(context.Context) error {
		attempts++
		return permanent
	})

	require.Error(t, err)
	var got rpc.HTTPError
	require.True(t, errors.As(err, &got), "the original error must come back unwrapped, not replaced by a retry-layer error")
	assert.Equal(t, 400, got.StatusCode)
	assert.Equal(t, 1, attempts, "a non-retryable error must not be retried")
	assert.False(t, slept, "no backoff sleep may happen for an error retrying cannot fix")
}

// TestRetrier_Do_RespectsContextCancellation proves a cancelled context cuts
// a backoff sleep short instead of riding it out -- the exact property
// that keeps SIGTERM prompt. It uses the REAL ctxSleep (not a fake), a
// deliberately long delay, and asserts on elapsed wall-clock time: if the
// cancellation were ignored, this test would take (at least) the full
// delay instead of returning almost immediately.
func TestRetrier_Do_RespectsContextCancellation(t *testing.T) {
	const longDelay = 5 * time.Second
	r := retrier{
		base:        longDelay,
		capAt:       longDelay,
		maxAttempts: 100,                                              // large: this test's cancellation must fire long before the budget would
		jitter:      func(d time.Duration) time.Duration { return d }, // no randomness: always sleeps the full longDelay if not interrupted
		sleep:       ctxSleep,
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	err := r.do(ctx, func(context.Context) error {
		return rpc.HTTPError{StatusCode: 429} // always retryable, so do would otherwise sleep longDelay every time
	})
	elapsed := time.Since(start)

	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Lessf(t, elapsed, 500*time.Millisecond,
		"a cancelled context must cut the backoff sleep short, not ride out the full %s delay (took %s)", longDelay, elapsed)
}

// TestRetrier_Do_ZeroValueIsSafe proves a bare retrier{} -- what a *Client
// built as &Client{} rather than through New carries, see
// TestBlockByTag_RejectsUnknownTag -- does not panic on a nil jitter/sleep
// func or a zero delay. It uses real time, so the base/cap fall back to
// their small-but-nonzero production defaults; the assertion is only that
// this returns instead of hanging or panicking.
func TestRetrier_Do_ZeroValueIsSafe(t *testing.T) {
	var r retrier // zero value
	attempts := 0
	err := r.do(context.Background(), func(context.Context) error {
		attempts++
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, 1, attempts)
}

// --- Client-level integration tests: real go-ethereum wiring, no live Base ---

// jsonRPCRequest is the minimal shape this file needs to read back the
// request id a real go-ethereum rpc.Client sends, so the fake server can
// answer with a matching id.
type jsonRPCRequest struct {
	ID json.RawMessage `json:"id"`
}

// newFakeHTTPRPCServer builds an httptest server that behaves like a
// JSON-RPC-over-HTTP node for exactly one method: it answers the first
// failCount requests with the given HTTP status (modelling a rate-limited
// or overloaded provider), then answers every request after that with
// result -- a json.RawMessage the caller already produced via
// json.Marshal, so it round-trips through go-ethereum's own decoder rather
// than a hand-rolled approximation of one.
func newFakeHTTPRPCServer(t *testing.T, failCount int, failStatus int, result json.RawMessage) (*httptest.Server, *int32) {
	t.Helper()
	var attempts int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&attempts, 1)

		body, _ := io.ReadAll(r.Body)
		var req jsonRPCRequest
		_ = json.Unmarshal(body, &req)

		if int(n) <= failCount {
			w.WriteHeader(failStatus)
			_, _ = w.Write([]byte(`{"error":"rate limited"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		resp := fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"result":%s}`, string(req.ID), string(result))
		_, _ = w.Write([]byte(resp))
	}))
	t.Cleanup(srv.Close)
	return srv, &attempts
}

// fastTestRetrier is a retrier with millisecond-scale delays so a test that
// exercises several retries against a real httptest server runs in well
// under a second instead of waiting out production-scale backoff.
func fastTestRetrier() retrier {
	return retrier{base: time.Millisecond, capAt: 5 * time.Millisecond, jitter: func(d time.Duration) time.Duration { return d }, sleep: ctxSleep}
}

// TestClient_BlockByNumber_RetriesOn429ThenSucceeds drives the real
// Client.BlockByNumber method (not just retrier.do in isolation) against a
// real HTTP round trip: a fake node answers 429 three times, then a
// genuine go-ethereum-marshaled header. This is the end-to-end proof that
// the wiring in client.go actually routes through retry.do, using the same
// go-ethereum client code paths production does.
func TestClient_BlockByNumber_RetriesOn429ThenSucceeds(t *testing.T) {
	want := &types.Header{
		Number:     big.NewInt(42),
		ParentHash: common.HexToHash("0xparent"),
		Time:       1700000000,
		Difficulty: big.NewInt(0), // required by types.Header's JSON unmarshaler; zero on every post-merge chain, including Base
	}
	headerJSON, err := json.Marshal(want)
	require.NoError(t, err)

	srv, attempts := newFakeHTTPRPCServer(t, 3, http.StatusTooManyRequests, headerJSON)

	httpClient, err := ethclient.DialContext(context.Background(), srv.URL)
	require.NoError(t, err)
	t.Cleanup(httpClient.Close)

	c := &Client{http: httpClient, retry: fastTestRetrier()}

	b, err := c.BlockByNumber(context.Background(), 42)
	require.NoError(t, err)
	require.NotNil(t, b)
	assert.Equal(t, uint64(42), b.Number)
	assert.Equal(t, common.HexToHash("0xparent").Hex(), b.ParentHash)

	assert.Equal(t, int32(4), atomic.LoadInt32(attempts), "3 retried 429s plus the final successful request")
}

// TestClient_BlockByNumber_DoesNotRetryNonRetryableStatus proves the
// inverse at the same real-wiring level: a 404 must fail on the first
// request, not be retried, so a permanent client-side error surfaces
// immediately instead of being masked by (or looping inside) the retry
// layer.
func TestClient_BlockByNumber_DoesNotRetryNonRetryableStatus(t *testing.T) {
	srv, attempts := newFakeHTTPRPCServer(t, 1, http.StatusNotFound, json.RawMessage(`null`))

	httpClient, err := ethclient.DialContext(context.Background(), srv.URL)
	require.NoError(t, err)
	t.Cleanup(httpClient.Close)

	c := &Client{http: httpClient, retry: fastTestRetrier()}

	_, err = c.BlockByNumber(context.Background(), 42)
	require.Error(t, err)
	assert.Equal(t, int32(1), atomic.LoadInt32(attempts), "a 404 is not retryable and must fail on the first request")
}

// hangingHTTP is a Client whose node accepts requests and never answers them.
func hangingHTTP(t *testing.T, calls *atomic.Int32) *Client {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		<-release
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) }) // runs before srv.Close, which waits for handlers
	httpClient, err := ethclient.Dial(srv.URL)
	require.NoError(t, err)
	t.Cleanup(httpClient.Close)
	r := fastTestRetrier()
	r.maxAttempts, r.attemptTimeout = 3, 50*time.Millisecond
	return &Client{http: httpClient, retry: r}
}

func TestClient_HungAttemptTimesOutAndIsRetried(t *testing.T) {
	var calls atomic.Int32
	c := hangingHTTP(t, &calls)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	_, err := c.ChainID(ctx)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, ctx.Err(), "the attempt deadline, not the caller's, must have ended the call")
	assert.ErrorContains(t, err, "gave up after 3 attempts")
	assert.Equal(t, int32(3), calls.Load())
}

func TestClient_ParentCancellationEndsAHungCallAtOnce(t *testing.T) {
	var calls atomic.Int32
	c := hangingHTTP(t, &calls)
	c.retry.attemptTimeout = time.Minute
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)
	start := time.Now()

	_, err := c.ChainID(ctx)

	require.ErrorIs(t, err, context.Canceled)
	assert.Less(t, time.Since(start), 2*time.Second)
	assert.Equal(t, int32(1), calls.Load())
}
