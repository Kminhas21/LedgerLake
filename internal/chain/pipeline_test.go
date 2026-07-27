package chain

import (
	"context"
	"math/big"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	gethmath "github.com/ethereum/go-ethereum/common/math"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"miniedge/blockchain/internal/store"
)

// Every chain fixture in this file is physically realizable, the same rule
// reorg_test.go follows: a block's ParentHash is always the hash of a block
// exactly one height below it, and no hash is ever reused at two heights.
// Naming: "0xh<height>" for the original chain, "0xh<height>b" for a
// competing fork block at the same height.

const testPoolAddr = "0xd0b53d9277642d899df5c87a3966a349a798f224"

// -----------------------------------------------------------------------
// Swap log decoding
// -----------------------------------------------------------------------

// realSwapLog is a verbatim Swap log emitted by the Base mainnet pool
// 0xd0b53d9277642d899df5c87a3966a349a798f224, fetched from
// https://mainnet.base.org via eth_getLogs and checked in as a literal so
// this test needs no network access. It is the strongest fixture
// available: real ABI-encoded bytes that happen to carry a *negative*
// amount0 and a *negative* tick, the two fields whose sign handling is
// easiest to get wrong.
//
// Expected values were computed independently of the Go decoder (by hand,
// in Python, from the raw two's-complement words):
//
//	amount0      = -107586862949846172
//	amount1      =  208906718
//	sqrtPriceX96 =  3490345831964003610779133
//	liquidity    =  1147579767651649046
//	tick         = -200612
func realSwapLog() Log {
	return Log{
		BlockNumber: 0x2ee35e4,
		BlockHash:   "0xa0bf06aeb9a209e0e81018347cefe8d96e2767523dbba6847b7f879fd7081aa8",
		TxHash:      "0x074fe1e96775100b89aec4b2e13a2c8d4a6a9c5fc98f57b228806697d1639a10",
		LogIndex:    0x117,
		Address:     testPoolAddr,
		Topics: [4]string{
			SwapEventTopic,
			"0x0000000000000000000000002626664c2603336e57b271c5c0b26f421741e481",
			"0x0000000000000000000000002626664c2603336e57b271c5c0b26f421741e481",
		},
		Data: common.FromHex(
			"0xfffffffffffffffffffffffffffffffffffffffffffffffffe81c65173603364" +
				"000000000000000000000000000000000000000000000000000000000c73a9de" +
				"00000000000000000000000000000000000000000002e31c06d4f67c0c25ddfd" +
				"0000000000000000000000000000000000000000000000000fed05b7f24d4616" +
				"fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffcf05c"),
	}
}

// encodeSwapData ABI-encodes the five non-indexed Swap fields exactly as
// the EVM would: five 32-byte big-endian words, signed values in two's
// complement (which is what U256Bytes produces).
func encodeSwapData(amount0, amount1, sqrtPX96, liquidity, tick *big.Int) []byte {
	out := make([]byte, 0, 160)
	for _, v := range []*big.Int{amount0, amount1, sqrtPX96, liquidity, tick} {
		out = append(out, gethmath.U256Bytes(new(big.Int).Set(v))...)
	}
	return out
}

// TestDecodeSwapLog_RealBaseMainnetLog decodes a real Base log and checks
// every field against values computed outside Go. A decoder that returns
// zeros (as the task brief's placeholder did) or that mishandles the
// two's-complement sign bit fails here.
func TestDecodeSwapLog_RealBaseMainnetLog(t *testing.T) {
	b := &Block{
		Number:     0x2ee35e4,
		Hash:       "0xa0bf06aeb9a209e0e81018347cefe8d96e2767523dbba6847b7f879fd7081aa8",
		ParentHash: "0x1111111111111111111111111111111111111111111111111111111111111111",
		Timestamp:  time.Unix(0x6a66c8ab, 0).UTC(),
	}

	ev, err := decodeSwapLog(b, realSwapLog())
	require.NoError(t, err)
	require.NotNil(t, ev)

	assert.Equal(t, "-107586862949846172", ev.Amount0, "amount0 is int256, and this one is negative")
	assert.Equal(t, "208906718", ev.Amount1)
	assert.Equal(t, "3490345831964003610779133", ev.SqrtPX96)
	assert.Equal(t, "1147579767651649046", ev.Liquidity)
	assert.Equal(t, int32(-200612), ev.Tick, "tick is int24, and this one is negative")

	assert.Equal(t, b.Number, ev.BlockNumber)
	assert.Equal(t, b.Hash, ev.BlockHash)
	assert.Equal(t, b.ParentHash, ev.ParentHash)
	assert.Equal(t, b.Timestamp, ev.BlockTimestamp)
	assert.Equal(t, uint32(0x117), ev.LogIndex)
	assert.Equal(t, "0x074fe1e96775100b89aec4b2e13a2c8d4a6a9c5fc98f57b228806697d1639a10", ev.TxHash)

	// Addresses are normalized to EIP-55 checksummed 20-byte form: the pool
	// arrives as a plain hex string, the sender as a 32-byte padded topic.
	assert.Equal(t, "0xd0b53D9277642d899DF5C87A3966A349A798F224", ev.Pool)
	assert.Equal(t, "0x2626664c2603336E57B271c5C0b26F421741e481", ev.Sender)
}

// TestDecodeSwapLog_SignedExtremes pins sign handling at the exact limits
// of each field's type. int24's two limits are the interesting ones: they
// are sign-extended across a full 32-byte word, so a decoder that reads
// the low bytes without honouring the sign bit produces garbage that is
// 2^24 off here, rather than a plausible-looking wrong number.
func TestDecodeSwapLog_SignedExtremes(t *testing.T) {
	maxUint160 := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 160), big.NewInt(1))
	maxUint128 := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 128), big.NewInt(1))
	minInt256 := new(big.Int).Neg(new(big.Int).Lsh(big.NewInt(1), 255))
	maxInt256 := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 255), big.NewInt(1))

	b := &Block{Number: 1, Hash: "0xh1", ParentHash: "0xh0", Timestamp: time.Unix(1, 0).UTC()}

	cases := []struct {
		name                                     string
		amount0, amount1, sqrtP, liquidity, tick *big.Int
		wantTick                                 int32
	}{
		{"min int24 tick", big.NewInt(-1), big.NewInt(1), maxUint160, maxUint128, big.NewInt(-8388608), -8388608},
		{"max int24 tick", minInt256, maxInt256, big.NewInt(0), big.NewInt(0), big.NewInt(8388607), 8388607},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			l := Log{
				Address: testPoolAddr,
				Topics:  [4]string{SwapEventTopic, paddedAddrTopic("11"), paddedAddrTopic("22")},
				Data:    encodeSwapData(tc.amount0, tc.amount1, tc.sqrtP, tc.liquidity, tc.tick),
			}
			ev, err := decodeSwapLog(b, l)
			require.NoError(t, err)
			require.NotNil(t, ev)

			assert.Equal(t, tc.amount0.String(), ev.Amount0)
			assert.Equal(t, tc.amount1.String(), ev.Amount1)
			assert.Equal(t, tc.sqrtP.String(), ev.SqrtPX96)
			assert.Equal(t, tc.liquidity.String(), ev.Liquidity)
			assert.Equal(t, tc.wantTick, ev.Tick)
		})
	}
}

// paddedAddrTopic builds the 32-byte topic form of an address whose 20
// bytes all repeat the given hex byte, the way an indexed address argument
// appears in a log.
func paddedAddrTopic(hexByte string) string {
	s := "0x"
	for i := 0; i < 12; i++ {
		s += "00"
	}
	for i := 0; i < 20; i++ {
		s += hexByte
	}
	return s
}

// TestDecodeSwapLog_RejectsMalformedPayload proves a Swap log whose data
// section is the wrong length is reported as an error rather than silently
// dropped. Silently returning nil (what the brief's placeholder did for
// len(Data) < 160) would lose a real swap with nothing ever failing.
func TestDecodeSwapLog_RejectsMalformedPayload(t *testing.T) {
	b := &Block{Number: 1, Hash: "0xh1", ParentHash: "0xh0", Timestamp: time.Unix(1, 0).UTC()}
	l := realSwapLog()
	l.Data = l.Data[:96]

	ev, err := decodeSwapLog(b, l)
	require.Error(t, err)
	assert.Nil(t, ev)
}

// TestDecodeSwapLog_SkipsNonSwapTopic proves a log that isn't a Swap event
// is skipped cleanly rather than misdecoded. A V3 pool also emits
// Mint/Burn/Collect, so a mis-set RPC filter must not corrupt swap_events.
func TestDecodeSwapLog_SkipsNonSwapTopic(t *testing.T) {
	b := &Block{Number: 1, Hash: "0xh1", ParentHash: "0xh0", Timestamp: time.Unix(1, 0).UTC()}
	l := realSwapLog()
	l.Topics[0] = "0x0c396cd989a39f4459b5fa1aed6a9a8dcdbc45908acfd67e028cd568da98982c" // Burn

	ev, err := decodeSwapLog(b, l)
	require.NoError(t, err)
	assert.Nil(t, ev)
}

// -----------------------------------------------------------------------
// Live-database pipeline tests
// -----------------------------------------------------------------------

// newTestPipeline builds a Pipeline against TEST_DATABASE_URL, skipping
// the calling test cleanly when that env var is absent (project rule:
// live-DB tests skip, never fail), and truncating first so each test
// starts from a known-empty schema.
func newTestPipeline(t *testing.T, lookback int) (*Pipeline, *fakeFetcher, *store.Store) {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping live DB test")
	}
	ctx := context.Background()
	s, err := store.Open(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })

	_, err = s.DB.ExecContext(ctx, "TRUNCATE swap_events, commit_log, blocks RESTART IDENTITY")
	require.NoError(t, err)

	f := newFakeFetcher()
	return NewPipeline(s, NewReorgDetector(f, lookback), testLogger()), f, s
}

func canonicalHash(n uint64) string { return "0xh" + strconv.FormatUint(n, 10) }

// pipelineBlock builds a canonical-chain block: 0xh<n>, parented on
// 0xh<n-1>.
func pipelineBlock(n uint64) *Block {
	return &Block{
		Number:     n,
		Hash:       canonicalHash(n),
		ParentHash: canonicalHash(n - 1),
		Timestamp:  time.Unix(1700000000+int64(n), 0).UTC(),
	}
}

// forkBlock builds a competing block at height n whose hash is 0xh<n>b.
func forkBlock(n uint64, parentHash string) *Block {
	return &Block{
		Number:     n,
		Hash:       canonicalHash(n) + "b",
		ParentHash: parentHash,
		Timestamp:  time.Unix(1700000500+int64(n), 0).UTC(),
	}
}

// swapLogFor builds a decodable Swap log belonging to block b, with
// per-block amounts so orphaned and re-ingested rows stay distinguishable.
func swapLogFor(b *Block, logIndex uint) Log {
	return Log{
		BlockNumber: b.Number,
		BlockHash:   b.Hash,
		TxHash:      "0xtx" + strconv.FormatUint(b.Number, 10) + b.Hash,
		LogIndex:    logIndex,
		Address:     testPoolAddr,
		Topics:      [4]string{SwapEventTopic, paddedAddrTopic("11"), paddedAddrTopic("22")},
		Data: encodeSwapData(
			big.NewInt(-int64(b.Number)*1000), // negative amount0, as a real sell would be
			big.NewInt(int64(b.Number)*2000),
			new(big.Int).Lsh(big.NewInt(1), 96),
			big.NewInt(1234567890),
			big.NewInt(-int64(b.Number)),
		),
	}
}

// feed pushes one block and one Swap log through the sink in the order the
// ingestor dispatches them: OnBlock first, then that block's logs.
func feed(t *testing.T, p *Pipeline, b *Block) error {
	t.Helper()
	ctx := context.Background()
	if err := p.OnBlock(ctx, b); err != nil {
		return err
	}
	return p.OnLog(ctx, b, swapLogFor(b, 0))
}

func countRows(t *testing.T, s *store.Store, q string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, s.DB.QueryRowContext(context.Background(), q, args...).Scan(&n))
	return n
}

// TestPipeline_HandlesReorg is the task's headline scenario: five
// canonical blocks each carrying a swap, then a competing tip that forked
// two blocks back. It exercises the whole chain of responsibility — the
// detector walks to the true common ancestor, the sink orphans exactly the
// abandoned range, and records exactly one rollback version for it in the
// same transaction.
func TestPipeline_HandlesReorg(t *testing.T) {
	p, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()

	for n := uint64(1); n <= 5; n++ {
		require.NoError(t, feed(t, p, pipelineBlock(n)))
	}
	require.Equal(t, 5, countRows(t, s, "SELECT count(*) FROM swap_events WHERE status = 'canonical'"))

	// The fork: blocks 4 and 5 are replaced. 0xh4b's parent is 0xh3, the
	// last block both chains share, so the true common ancestor is 3 and
	// the true depth is 2 — not the depth of 1 the retired tip-only check
	// assumed for every fork.
	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	// Only the node knows 0xh4b at first: the new head (5') arrives over
	// the subscription and the detector has to walk back to it by hash.
	fetcher.add(fork4)

	var seen []ReorgEvent
	p.WatchReorgs(func(ev ReorgEvent) { seen = append(seen, ev) })

	require.NoError(t, feed(t, p, fork5))

	require.Len(t, seen, 1, "observers must be told about the reorg, exactly once")
	assert.Equal(t, uint64(5), seen[0].OldTip)
	assert.Equal(t, uint64(5), seen[0].NewTip)
	assert.Equal(t, uint64(3), seen[0].CommonAncestor,
		"the common ancestor must be walked to, not assumed to be NewTip-1")
	assert.Equal(t, 2, seen[0].Depth)
	assert.NoError(t, p.Halted(), "an ordinary reorg is not a halt condition")

	// The abandoned fork's rows are relabeled, never deleted.
	assert.Equal(t, 2, countRows(t, s,
		"SELECT count(*) FROM swap_events WHERE status = 'orphaned' AND block_hash IN ($1, $2)",
		canonicalHash(4), canonicalHash(5)))
	assert.Equal(t, 3, countRows(t, s,
		"SELECT count(*) FROM swap_events WHERE status = 'canonical' AND block_number <= 3"))
	assert.Equal(t, 0, countRows(t, s,
		"SELECT count(*) FROM swap_events WHERE status = 'canonical' AND block_number > 3 AND block_hash NOT IN ($1, $2)",
		fork4.Hash, fork5.Hash))

	// Exactly one rollback version, covering exactly the orphaned range,
	// with a truthful row count. This is the invariant Task 5 built the
	// pieces for but deliberately left with no production path enforcing it.
	assert.Equal(t, 1, countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'rollback'"))
	var start, end, affected int
	require.NoError(t, s.DB.QueryRowContext(ctx,
		`SELECT block_range_start, block_range_end, affected_row_count
		   FROM commit_log WHERE operation = 'rollback'`).Scan(&start, &end, &affected))
	assert.Equal(t, 4, start)
	assert.Equal(t, 5, end)
	assert.Equal(t, 2, affected)

	// The stale blocks rows are gone and the fork's tip took height 5, so
	// LastKnownBlock reflects the new canonical chain. Without MarkOrphaned's
	// DELETE, AppendBlock's ON CONFLICT (block_number) DO NOTHING would have
	// left 0xh5 sitting at height 5 permanently.
	var hash5 string
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT block_hash FROM blocks WHERE block_number = 5").Scan(&hash5))
	assert.Equal(t, fork5.Hash, hash5)
	assert.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM blocks WHERE block_number = 4"),
		"height 4's stale row is deleted; the ingestor's backfill re-appends the fork's block")

	// The backfill the ingestor performs next lands cleanly, with no second
	// reorg reported.
	require.NoError(t, feed(t, p, fork4))
	assert.Len(t, seen, 1, "re-ingesting the new fork must not look like another reorg")
	var hash4 string
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT block_hash FROM blocks WHERE block_number = 4").Scan(&hash4))
	assert.Equal(t, fork4.Hash, hash4)
	assert.Equal(t, 2, countRows(t, s,
		"SELECT count(*) FROM swap_events WHERE status = 'canonical' AND block_number IN (4, 5)"))
	assert.Equal(t, 1, countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'rollback'"),
		"one reorg, one rollback version — re-ingestion must not add another")
}

// TestPipeline_ChainGapIsAdvisory proves ErrChainGap does not stop
// ingestion. The detector raises it after any reconnect that skipped
// heights; halting on it would wedge the indexer on a routine, expected
// event.
func TestPipeline_ChainGapIsAdvisory(t *testing.T) {
	p, _, s := newTestPipeline(t, 64)
	ctx := context.Background()

	require.NoError(t, p.OnBlock(ctx, pipelineBlock(10)))
	// Block 20 arrives with 11..19 never recorded: continuity is
	// unverifiable, but nothing says the chain reorganized.
	require.NoError(t, p.OnBlock(ctx, pipelineBlock(20)), "a chain gap must not fail the block")

	assert.NoError(t, p.Halted())
	assert.Equal(t, 2, countRows(t, s, "SELECT count(*) FROM blocks"))
	assert.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'rollback'"))
}

// TestPipeline_ReorgBeyondLookbackHalts proves ErrNoCommonAncestor is
// treated as a stop-and-alert condition rather than a log line: the
// pipeline latches into a halted state, tells its operator hook, and
// refuses all further writes.
//
// The fixture is a genuine four-block-deep reorg against a two-block
// lookback window, with the node happily serving every block of the new
// fork — so the walk fails for the one reason that matters, exhausting the
// window, and not because a fetch broke. A fork that deep cannot be
// orphaned correctly (the detector cannot prove where the chains diverged),
// and carrying on would quietly index two chains at once.
func TestPipeline_ReorgBeyondLookbackHalts(t *testing.T) {
	p, fetcher, s := newTestPipeline(t, 2)
	ctx := context.Background()

	for n := uint64(1); n <= 5; n++ {
		require.NoError(t, feed(t, p, pipelineBlock(n)))
	}

	var halted []error
	p.OnHalt(func(err error) { halted = append(halted, err) })

	// A fork rooted at block 1: 0xh2b..0xh5b. The common ancestor is 1,
	// four blocks below the tip and well outside the 2-block window.
	fork2 := forkBlock(2, canonicalHash(1))
	fork3 := forkBlock(3, fork2.Hash)
	fork4 := forkBlock(4, fork3.Hash)
	fork5 := forkBlock(5, fork4.Hash)
	fetcher.add(fork2).add(fork3).add(fork4)

	err := p.OnBlock(ctx, fork5)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrPipelineHalted)
	assert.ErrorIs(t, err, ErrNoCommonAncestor)

	require.Len(t, halted, 1, "the operator hook fires exactly once")
	require.Error(t, p.Halted())

	// Latched: later work is refused rather than written onto an index
	// whose reorg was never resolved.
	before := countRows(t, s, "SELECT count(*) FROM blocks")
	assert.ErrorIs(t, p.OnBlock(ctx, pipelineBlock(6)), ErrPipelineHalted)
	assert.ErrorIs(t, p.OnLog(ctx, pipelineBlock(6), swapLogFor(pipelineBlock(6), 0)), ErrPipelineHalted)
	assert.Equal(t, before, countRows(t, s, "SELECT count(*) FROM blocks"))
	assert.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM swap_events WHERE status = 'orphaned'"),
		"nothing may be orphaned on the strength of a guess")
	assert.Len(t, halted, 1, "halting is latched, so the hook is not re-fired")
}

// TestPipeline_FetchFailureIsRetryable proves the third sentinel is
// handled differently from the other two. A failed BlockByHash leaves the
// detector's state untouched — the block is not recorded and no ring entry
// is dropped — so the same head redelivered re-derives the very same
// reorg. That makes it a transient error to surface and retry, not a
// reason to stop the indexer.
func TestPipeline_FetchFailureIsRetryable(t *testing.T) {
	p, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()

	for n := uint64(1); n <= 3; n++ {
		require.NoError(t, feed(t, p, pipelineBlock(n)))
	}

	fork2 := forkBlock(2, canonicalHash(1))
	fork3 := forkBlock(3, fork2.Hash)
	// The node cannot serve 0xh2b yet, so the walk cannot be completed.

	err := p.OnBlock(ctx, fork3)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrFetchBlock)
	assert.NotErrorIs(t, err, ErrPipelineHalted)
	assert.NoError(t, p.Halted(), "a transient RPC failure must not halt the indexer")
	assert.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM swap_events WHERE status = 'orphaned'"))

	// Once the node catches up, redelivering the same head resolves the
	// reorg exactly as it would have the first time.
	fetcher.add(fork2)
	require.NoError(t, p.OnBlock(ctx, fork3))
	assert.Equal(t, 1, countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'rollback'"))
	assert.Equal(t, 2, countRows(t, s, "SELECT count(*) FROM swap_events WHERE status = 'orphaned'"))
}

// TestPipeline_ReorgWriteFailureHalts proves a *failed* rollback is fatal.
// By the time CheckAncestor hands back a ReorgEvent it has already
// recorded the new block and dropped the old fork from its ring, so the
// same head redelivered yields (nil, nil) and the reorg can never be
// re-derived from the stream. Retrying would append the new fork onto an
// index that still calls the old fork canonical, so the only safe response
// is to stop and let an operator resume from the store.
//
// The failure is induced the way the schema itself defines one: a
// finalized row inside the range, which MarkOrphaned refuses outright
// because finalized rows are immutable.
func TestPipeline_ReorgWriteFailureHalts(t *testing.T) {
	p, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()

	for n := uint64(1); n <= 5; n++ {
		require.NoError(t, feed(t, p, pipelineBlock(n)))
	}
	_, err := s.DB.ExecContext(ctx,
		"UPDATE swap_events SET confidence = 'finalized' WHERE block_number = 4")
	require.NoError(t, err)

	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	fetcher.add(fork4)

	err = p.OnBlock(ctx, fork5)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrPipelineHalted)
	require.Error(t, p.Halted())

	// Nothing partially applied: no rollback version without orphaned
	// rows, and no orphaned rows without a version.
	assert.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'rollback'"))
	assert.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM swap_events WHERE status = 'orphaned'"))
	assert.Equal(t, 5, countRows(t, s, "SELECT count(*) FROM blocks"),
		"the new fork's block must not land without its rollback")
}

// TestPipeline_OnLogIsIdempotent proves a redelivered log (the ordinary
// consequence of a gap backfill re-fetching a height) neither duplicates
// the swap row nor invents a second version for a write that changed
// nothing. commit_log rows are permanent, so a phantom version is not
// something a later pass could clean up.
func TestPipeline_OnLogIsIdempotent(t *testing.T) {
	p, _, s := newTestPipeline(t, 64)
	ctx := context.Background()

	b := pipelineBlock(1)
	require.NoError(t, p.OnBlock(ctx, b))
	require.NoError(t, p.OnLog(ctx, b, swapLogFor(b, 0)))
	require.NoError(t, p.OnLog(ctx, b, swapLogFor(b, 0)))

	assert.Equal(t, 1, countRows(t, s, "SELECT count(*) FROM swap_events"))
	assert.Equal(t, 1, countRows(t, s,
		"SELECT count(*) FROM commit_log WHERE table_name = 'swap_events' AND operation = 'append'"))

	var affected int
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT affected_row_count FROM commit_log WHERE operation = 'append'").Scan(&affected))
	assert.Equal(t, 1, affected)
}

// TestPipeline_ResumeRecoversFromStore proves the recovery path the
// detector's caller contract demands. The detector's history lives in
// memory only, so after a restart the store is the sole authority on where
// ingestion should continue from. Resume reads that point and reseeds the
// ring, so the first block after a restart is still checked for continuity
// instead of being trusted as a cold start.
func TestPipeline_ResumeRecoversFromStore(t *testing.T) {
	p, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()

	for n := uint64(1); n <= 3; n++ {
		require.NoError(t, feed(t, p, pipelineBlock(n)))
		fetcher.add(pipelineBlock(n))
	}

	// A fresh process: new detector, empty ring, same store.
	restarted := NewPipeline(s, NewReorgDetector(fetcher, 64), testLogger())
	n, hash, err := restarted.Resume(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(3), n)
	assert.Equal(t, canonicalHash(3), hash)

	// The reseeded ring makes a reorg straddling the restart visible.
	// Without reseeding, 0xh3b would be the first block this detector ever
	// saw and would sail through as a cold start, leaving block 3's swap
	// canonical on both forks at once.
	var seen []ReorgEvent
	restarted.WatchReorgs(func(ev ReorgEvent) { seen = append(seen, ev) })
	require.NoError(t, restarted.OnBlock(ctx, forkBlock(3, canonicalHash(2))))

	require.Len(t, seen, 1)
	assert.Equal(t, uint64(2), seen[0].CommonAncestor)
	assert.Equal(t, 1, seen[0].Depth)
	assert.Equal(t, 1, countRows(t, s, "SELECT count(*) FROM swap_events WHERE status = 'orphaned'"))
}

// TestPipeline_ResumeOnEmptyStore proves a first-ever start is a normal
// state, not an error: there is nothing to resume from and nothing to
// seed.
func TestPipeline_ResumeOnEmptyStore(t *testing.T) {
	p, _, _ := newTestPipeline(t, 64)

	n, hash, err := p.Resume(context.Background())
	require.NoError(t, err)
	assert.Zero(t, n)
	assert.Empty(t, hash)
}

// TestIngestorPipeline_DeepReorgReingestsWholeFork is the end-to-end test
// this task exists for: a real Ingestor, a real ReorgDetector and a real
// Postgres-backed Pipeline, driven through a reorg two blocks deep.
//
// It covers the half of reorg handling that orphaning alone does not.
// Rolling back tells the index what is no longer true; it does not fetch
// what replaced it. Because MarkOrphaned deletes the abandoned fork's
// blocks rows, every height between the common ancestor and the old tip
// is left empty — and the ingestor, whose backfill cursor still points at
// the old tip, would sail straight past them. Wiring the reorg back into
// Ingestor.RewindTo is what makes the next head backfill the new fork
// instead, so the index ends up holding the whole replacement chain rather
// than just its tip.
func TestIngestorPipeline_DeepReorgReingestsWholeFork(t *testing.T) {
	p, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()

	client := newFakeRPCClient()
	ing := NewIngestor(client, p, testPoolAddr, testLogger())
	// The one line a main() has to write: a resolved reorg moves the
	// ingestor's backfill cursor back to the common ancestor.
	p.WatchReorgs(func(ev ReorgEvent) { ing.RewindTo(ev.CommonAncestor) })

	// The original chain, blocks 1..5, one swap each.
	for n := uint64(1); n <= 5; n++ {
		b := pipelineBlock(n)
		client.addBlock(b)
		client.addLog(n, swapLogFor(b, 0))
		require.NoError(t, ing.processBlock(ctx, b))
	}
	require.Equal(t, 5, countRows(t, s, "SELECT count(*) FROM blocks"))

	// Blocks 4 and 5 are replaced by a fork rooted at block 3. The node now
	// serves the fork at those heights.
	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	fork6 := forkBlock(6, fork5.Hash)
	for _, b := range []*Block{fork4, fork5, fork6} {
		client.addBlock(b)
		fetcher.add(b)
	}
	client.setLogs(4, swapLogFor(fork4, 0))
	client.setLogs(5, swapLogFor(fork5, 0))
	client.setLogs(6, swapLogFor(fork6, 0))

	// The new head arrives at the same height as the old tip, so there is
	// no gap for the ingestor to backfill and the reorg surfaces here.
	require.NoError(t, ing.processBlock(ctx, fork5))
	require.NoError(t, p.Halted())

	// Height 4 is now empty: its old row was deleted as part of the
	// rollback, and nothing has fetched the fork's replacement yet.
	require.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM blocks WHERE block_number = 4"))

	// The next head is where the rewind pays off: the ingestor backfills
	// from the common ancestor, so block 4' is fetched and ingested rather
	// than skipped.
	require.NoError(t, ing.processBlock(ctx, fork6))

	assert.Equal(t, 6, countRows(t, s, "SELECT count(*) FROM blocks"))
	for _, want := range []struct {
		number uint64
		hash   string
	}{{4, fork4.Hash}, {5, fork5.Hash}, {6, fork6.Hash}} {
		var got string
		require.NoError(t, s.DB.QueryRowContext(ctx,
			"SELECT block_hash FROM blocks WHERE block_number = $1", want.number).Scan(&got))
		assert.Equal(t, want.hash, got, "height %d must hold the new fork's block", want.number)
	}

	// Every height on the new canonical chain has a live swap row, and the
	// two the fork replaced are kept as history rather than deleted.
	assert.Equal(t, 6, countRows(t, s, "SELECT count(*) FROM swap_events WHERE status = 'canonical'"))
	assert.Equal(t, 2, countRows(t, s, "SELECT count(*) FROM swap_events WHERE status = 'orphaned'"))
	assert.Equal(t, 1, countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'rollback'"),
		"one reorg, one rollback version — the re-ingestion must not add another")
}
