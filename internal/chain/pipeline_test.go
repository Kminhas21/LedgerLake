package chain

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	gethmath "github.com/ethereum/go-ethereum/common/math"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"miniedge/blockchain/internal/metrics"
	"miniedge/blockchain/internal/store"
	"miniedge/blockchain/internal/testdb"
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

	// `go test ./...` runs this package and internal/store in parallel
	// against the one database TEST_DATABASE_URL names, and both truncate.
	// The lock is what stops one package's truncate from deleting rows the
	// other package's test just wrote — see internal/testdb.
	release, err := testdb.Acquire(ctx, s.DB)
	require.NoError(t, err)
	t.Cleanup(release)

	// view_output is truncated alongside the rest: TestPipeline_ReorgInvalidatesViewOutput
	// below seeds it directly (this package must not import internal/views'
	// test helpers, mirroring the independence internal/views itself
	// maintains from internal/store), and every other test in this file
	// benefits from starting with the same clean slate.
	_, err = s.DB.ExecContext(ctx, "TRUNCATE swap_events, commit_log, blocks, view_output RESTART IDENTITY")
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

// addFork registers on fetcher a fork leaving the canonical chain just above
// ancestor, and returns its block at tip.
func addFork(fetcher *fakeFetcher, ancestor, tip uint64) *Block {
	b := forkBlock(ancestor+1, canonicalHash(ancestor))
	fetcher.add(b)
	for n := ancestor + 2; n <= tip; n++ {
		b = forkBlock(n, b.Hash)
		fetcher.add(b)
	}
	return b
}

// altForkBlock builds a block on a *second* competing fork at height n,
// hashed 0xh<n>c so it can never be confused with the 0xh<n>b fork or with
// the original chain's 0xh<n>.
func altForkBlock(n uint64, parentHash string) *Block {
	return &Block{
		Number:     n,
		Hash:       canonicalHash(n) + "c",
		ParentHash: parentHash,
		Timestamp:  time.Unix(1700000900+int64(n), 0).UTC(),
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

// feed pushes one block and its single Swap log through the sink the way
// the ingestor dispatches them: together, in one call.
func feed(t *testing.T, p *Pipeline, b *Block) error {
	t.Helper()
	return p.OnBlock(context.Background(), b, []Log{swapLogFor(b, 0)})
}

func countRows(t *testing.T, s *store.Store, q string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, s.DB.QueryRowContext(context.Background(), q, args...).Scan(&n))
	return n
}

// nonLinkingPairs counts adjacent heights in blocks whose hashes do not
// chain: a row at N+1 whose parent_hash is not the hash of the row at N.
//
// This is the property "no gaps in block_number" does *not* give you, and
// the distinction is the whole of Critical 1. A stale row left behind at
// some height by AppendBlock's ON CONFLICT DO NOTHING keeps the height
// occupied, so every contiguity check passes while the recorded chain is
// spliced together out of two different forks.
func nonLinkingPairs(t *testing.T, s *store.Store) int {
	t.Helper()
	return countRows(t, s, `
		SELECT count(*) FROM blocks b
		JOIN blocks p ON p.block_number = b.block_number - 1
		WHERE b.parent_hash <> p.block_hash`)
}

// blockHashAt returns the hash recorded at a height, or "" if that height
// has no row.
func blockHashAt(t *testing.T, s *store.Store, n uint64) string {
	t.Helper()
	var h string
	err := s.DB.QueryRowContext(context.Background(),
		"SELECT block_hash FROM blocks WHERE block_number = $1", n).Scan(&h)
	if err != nil {
		return ""
	}
	return h
}

// swapStatusFor returns the status of the swap row belonging to one
// specific block hash, or "" when no such row exists. Keying on the hash
// rather than the height is what lets these tests tell two forks' rows at
// the same height apart.
func swapStatusFor(t *testing.T, s *store.Store, blockHash string) string {
	t.Helper()
	var st string
	err := s.DB.QueryRowContext(context.Background(),
		"SELECT status FROM swap_events WHERE block_hash = $1", blockHash).Scan(&st)
	if err != nil {
		return ""
	}
	return st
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

	// Captured before the reorg so the rollback's parent_version_id can be
	// checked against the real tip of swap_events' commit_log chain at the
	// moment it was written, not merely asserted non-NULL. Each of the
	// five blocks above recorded one 'append', so this is block 5's.
	var lastAppendBeforeReorg int64
	require.NoError(t, s.DB.QueryRowContext(ctx,
		`SELECT version_id FROM commit_log
		   WHERE table_name = 'swap_events' AND operation = 'append'
		   ORDER BY version_id DESC LIMIT 1`).Scan(&lastAppendBeforeReorg))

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
	var rollbackVersion int64
	var start, end, affected int
	require.NoError(t, s.DB.QueryRowContext(ctx,
		`SELECT version_id, block_range_start, block_range_end, affected_row_count
		   FROM commit_log WHERE operation = 'rollback'`).Scan(&rollbackVersion, &start, &end, &affected))
	assert.Equal(t, 4, start)
	assert.Equal(t, 5, end)
	assert.Equal(t, 2, affected)

	// Task 20: the rollback's parent_version_id must chain onto
	// swap_events' real history — the append that immediately preceded it
	// — not be NULL (the pre-Task-20 bug: every RecordCommit call passed
	// nil) and not point at some other table's commit.
	var rollbackParent sql.NullInt64
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT parent_version_id FROM commit_log WHERE version_id = $1", rollbackVersion,
	).Scan(&rollbackParent))
	require.True(t, rollbackParent.Valid,
		"the rollback must chain onto swap_events' prior history, not start a fresh root")
	assert.Equal(t, lastAppendBeforeReorg, rollbackParent.Int64,
		"the rollback's parent must be the append that immediately preceded it in swap_events' chain")

	// The rollback and the fork's own append (fork5's swap row — a fresh
	// insert, since block_hash "0xh5b" never existed before) commit
	// together in OnBlock's single transaction; see the "One transaction"
	// comment above the WithTx call in pipeline.go. RecordCommit derives
	// parent_version_id from a correlated subquery that sees the current
	// transaction's own uncommitted writes as well as already-committed
	// ones, so this append must chain onto the rollback that landed one
	// statement earlier in that same transaction — not onto whatever
	// swap_events' tip was before the transaction began (which would be
	// lastAppendBeforeReorg, the wrong answer if same-transaction
	// visibility were ever broken).
	var reorgAppendVersion int64
	err := s.DB.QueryRowContext(ctx,
		`SELECT version_id FROM commit_log
		   WHERE table_name = 'swap_events' AND operation = 'append' AND parent_version_id = $1`,
		rollbackVersion,
	).Scan(&reorgAppendVersion)
	require.NoError(t, err,
		"the append recorded in the same transaction as the rollback must name it as parent")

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

	// The backfill's own append (block 4's fork swap row) must chain onto
	// the append that landed inside the reorg's transaction, proving the
	// chain keeps extending correctly across a later, separate transaction
	// too — not just within the one the rollback and its append shared.
	var backfillAppendParent sql.NullInt64
	require.NoError(t, s.DB.QueryRowContext(ctx,
		`SELECT parent_version_id FROM commit_log
		   WHERE table_name = 'swap_events' AND operation = 'append'
		   ORDER BY version_id DESC LIMIT 1`).Scan(&backfillAppendParent))
	require.True(t, backfillAppendParent.Valid)
	assert.Equal(t, reorgAppendVersion, backfillAppendParent.Int64,
		"the backfill's append must chain onto the reorg transaction's append, not skip it or fork the chain")
}

// TestPipeline_ReorgIncrementsMetrics is TestPipeline_HandlesReorg's fixture
// (five canonical blocks, then a two-block-deep fork) with a metrics
// instance attached, proving OnBlock's own committed reorg is what drives
// ReorgsDetected and RowsOrphaned -- not merely that calling those
// collectors directly works (internal/metrics/metrics_test.go already
// covers that in isolation).
//
// The registry is built fresh in this test, never chain.DefaultMetrics or
// prometheus.DefaultRegisterer: see internal/metrics' own doc comment for
// why a shared default would make this assertion meaningless the moment a
// second test in this binary also drove a reorg through it.
func TestPipeline_ReorgIncrementsMetrics(t *testing.T) {
	p, fetcher, _ := newTestPipeline(t, 64)
	reg := prometheus.NewRegistry()
	m := metrics.NewIndexerMetrics(reg)
	p.SetMetrics(m)

	for n := uint64(1); n <= 5; n++ {
		require.NoError(t, feed(t, p, pipelineBlock(n)))
	}
	assert.Equal(t, float64(0), testutil.ToFloat64(m.RowsOrphaned),
		"ordinary block ingestion with no reorg must not touch the orphan counter")

	// The same depth-2 fork TestPipeline_HandlesReorg drives: common
	// ancestor 3, orphaning blocks 4 and 5 (2 rows, one swap each).
	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	fetcher.add(fork4)

	require.NoError(t, feed(t, p, fork5))

	assert.Equal(t, float64(1), testutil.ToFloat64(m.ReorgsDetected.WithLabelValues(metrics.DepthBucket(2))),
		"one reorg of depth 2 must land in the depth_bucket=\"2-5\" series")
	assert.Equal(t, float64(0), testutil.ToFloat64(m.ReorgsDetected.WithLabelValues(metrics.DepthBucket(1))),
		"a depth-2 reorg must not also be counted under a different bucket")
	assert.Equal(t, float64(2), testutil.ToFloat64(m.RowsOrphaned),
		"exactly the 2 rows MarkOrphaned actually touched (block 4 and block 5's swaps)")

	// Re-ingesting the new fork's block 4 must not double-count: it is the
	// same commit_log invariant TestPipeline_HandlesReorg checks for
	// commit_log rows, applied to the metrics that are supposed to track it.
	require.NoError(t, feed(t, p, fork4))
	assert.Equal(t, float64(1), testutil.ToFloat64(m.ReorgsDetected.WithLabelValues(metrics.DepthBucket(2))),
		"re-ingesting the replacement fork must not report a second reorg")
	assert.Equal(t, float64(2), testutil.ToFloat64(m.RowsOrphaned))
}

// insertViewOutputRow seeds one view_output row directly with plain SQL,
// mirroring insertSwap's own reasoning: internal/chain must not import
// internal/views' test helpers just to seed a table, and view_output has no
// foreign key into materialized_views (see migrations/004_views.up.sql), so
// a bare INSERT is all seeding it ever needs.
func insertViewOutputRow(t *testing.T, s *store.Store, viewName string, windowStart, windowEnd time.Time) {
	t.Helper()
	_, err := s.DB.ExecContext(context.Background(), `
		INSERT INTO view_output (view_name, version, window_start, window_end, value)
		VALUES ($1, 1, $2, $3, 0)
	`, viewName, windowStart, windowEnd)
	require.NoError(t, err)
}

// TestPipeline_ReorgInvalidatesViewOutput is the test this task exists for:
// it proves the *wiring*, not just the views.InvalidateAllOverlapping
// primitive views' own package tests already cover in isolation. A reorg
// through the pipeline must leave view_output windows computed from the
// orphaned block range gone, committed atomically with the orphaned swap
// rows themselves — not merely deletable by some later, separate call.
//
// If InvalidateAllOverlapping were never wired into OnBlock's transaction,
// this test is the one that would catch it: the primitive's own tests pass
// regardless, because they call it directly.
func TestPipeline_ReorgInvalidatesViewOutput(t *testing.T) {
	p, fetcher, s := newTestPipeline(t, 64)

	for n := uint64(1); n <= 5; n++ {
		require.NoError(t, feed(t, p, pipelineBlock(n)))
	}

	// A window computed from the swaps at blocks 4 and 5 -- exactly the
	// range the fork below orphans -- and a control window computed from
	// block 1, which this reorg never touches.
	staleStart, staleEnd := pipelineBlock(4).Timestamp, pipelineBlock(5).Timestamp
	insertViewOutputRow(t, s, "rolling_volume", staleStart, staleEnd)
	liveTS := pipelineBlock(1).Timestamp
	insertViewOutputRow(t, s, "rolling_volume", liveTS, liveTS)

	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	fetcher.add(fork4)

	require.NoError(t, feed(t, p, fork5))

	// The orphaning and the invalidation it drives are both visible here,
	// in the same committed state -- proving they landed in the one
	// transaction OnBlock opens, not two separate writes a crash could
	// split apart.
	assert.Equal(t, 2, countRows(t, s, "SELECT count(*) FROM swap_events WHERE status = 'orphaned'"))
	assert.Equal(t, 0, countRows(t, s,
		"SELECT count(*) FROM view_output WHERE view_name = 'rolling_volume' AND window_start = $1 AND window_end = $2",
		staleStart, staleEnd),
		"the window computed from the orphaned range must be gone")
	assert.Equal(t, 1, countRows(t, s,
		"SELECT count(*) FROM view_output WHERE view_name = 'rolling_volume' AND window_start = $1", liveTS),
		"a window outside the reorged range must survive")
}

// TestPipeline_ChainGapIsAdvisory proves ErrChainGap does not stop
// ingestion. The detector raises it after any reconnect that skipped
// heights; halting on it would wedge the indexer on a routine, expected
// event.
func TestPipeline_ChainGapIsAdvisory(t *testing.T) {
	p, _, s := newTestPipeline(t, 64)
	ctx := context.Background()

	require.NoError(t, p.OnBlock(ctx, pipelineBlock(10), nil))
	// Block 20 arrives with 11..19 never recorded: continuity is
	// unverifiable, but nothing says the chain reorganized.
	require.NoError(t, p.OnBlock(ctx, pipelineBlock(20), nil), "a chain gap must not fail the block")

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

	err := p.OnBlock(ctx, fork5, nil)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrPipelineHalted)
	assert.ErrorIs(t, err, ErrNoCommonAncestor)

	require.Len(t, halted, 1, "the operator hook fires exactly once")
	require.Error(t, p.Halted())

	// Latched: later work is refused rather than written onto an index
	// whose reorg was never resolved.
	before := countRows(t, s, "SELECT count(*) FROM blocks")
	assert.ErrorIs(t, p.OnBlock(ctx, pipelineBlock(6), []Log{swapLogFor(pipelineBlock(6), 0)}), ErrPipelineHalted)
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

	err := p.OnBlock(ctx, fork3, nil)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrFetchBlock)
	assert.NotErrorIs(t, err, ErrPipelineHalted)
	assert.NoError(t, p.Halted(), "a transient RPC failure must not halt the indexer")
	assert.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM swap_events WHERE status = 'orphaned'"))

	// Once the node catches up, redelivering the same head resolves the
	// reorg exactly as it would have the first time.
	fetcher.add(fork2)
	require.NoError(t, p.OnBlock(ctx, fork3, nil))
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

	err = p.OnBlock(ctx, fork5, nil)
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

// TestPipeline_ReorgWriteFailureDoesNotIncrementMetrics is
// TestPipeline_ReorgWriteFailureHalts's fixture (a rollback whose
// transaction fails because a finalized row sits inside the range
// MarkOrphaned must clear) with a metrics instance attached.
//
// This is the direct test for the after-commit placement this task's brief
// calls "the most valuable one here": OnBlock's metrics recording sits
// after the `if txErr != nil { return ... }` check, never inside the
// WithTx closure, specifically so a transaction that rolls back is never
// counted. A recording call that had drifted inside the closure -- even
// after MarkOrphaned's own successful write, since the transaction as a
// whole still rolls back when a later statement in it fails -- would
// increment ReorgsDetected here despite nothing landing in the database,
// and this is the only test in this package that would catch it.
func TestPipeline_ReorgWriteFailureDoesNotIncrementMetrics(t *testing.T) {
	p, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()
	reg := prometheus.NewRegistry()
	m := metrics.NewIndexerMetrics(reg)
	p.SetMetrics(m)

	for n := uint64(1); n <= 5; n++ {
		require.NoError(t, feed(t, p, pipelineBlock(n)))
	}
	_, err := s.DB.ExecContext(ctx,
		"UPDATE swap_events SET confidence = 'finalized' WHERE block_number = 4")
	require.NoError(t, err)

	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	fetcher.add(fork4)

	err = p.OnBlock(ctx, fork5, nil)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrPipelineHalted)

	// The database-level assertions TestPipeline_ReorgWriteFailureHalts
	// already makes (no rollback row, no orphaned row) prove nothing
	// committed. These prove the metrics agree with the database: a rolled
	// back transaction must leave both collectors exactly where they
	// started, across every depth_bucket a reorg of this depth could have
	// landed in, not just the one it would have used.
	for _, bucket := range []string{"0", "1", "2-5", "6-20", "21-64", "65-640", "641+"} {
		assert.Equalf(t, float64(0), testutil.ToFloat64(m.ReorgsDetected.WithLabelValues(bucket)),
			"depth_bucket=%q must still read zero after a reorg whose transaction rolled back", bucket)
	}
	assert.Equal(t, float64(0), testutil.ToFloat64(m.RowsOrphaned),
		"a rolled-back transaction must not add to RowsOrphaned even though MarkOrphaned briefly succeeded inside it")
}

// installRollbackInsertFailureTrigger installs a Postgres trigger that
// fails exactly one specific commit_log INSERT: a 'rollback' row for
// swap_events whose range starts at block 4 -- precisely the row OnBlock's
// reorg branch tries to write via RecordCommit right after MarkOrphaned's
// UPDATE/DELETE have already run in the same transaction (see
// TestPipeline_ReorgWriteFailureAfterAWriteHaltsCleanly).
//
// This exists because every other induced-failure fixture in this file
// (TestPipeline_ReorgWriteFailureHalts and its metrics counterpart) fails
// inside MarkOrphaned's own upfront countFinalized guard, before any write
// has happened at all -- which cannot distinguish "nothing runs after a
// failure here" from "something ran after a failure here and then correctly
// rolled back", because in that fixture nothing downstream of the guard
// ever executes either way. A trigger is what lets a test provoke a failure
// *after* a genuine write, without touching production code to do it.
//
// It is scoped as narrowly as the WHEN clause allows (table_name,
// operation and the exact range start this test's own fixture produces)
// so it can never fire for a commit_log row any other test in this
// sequentially-run package writes; testdb.Acquire (held for this test's
// entire lifetime via newTestPipeline) keeps any other package's tests
// from touching commit_log while it exists. t.Cleanup drops it
// unconditionally, including on failure, so a leftover trigger can never
// outlive this test and break every later 'rollback' insert in the suite.
func installRollbackInsertFailureTrigger(t *testing.T, db *sql.DB) {
	t.Helper()
	ctx := context.Background()

	_, err := db.ExecContext(ctx, `
		CREATE OR REPLACE FUNCTION chain_test_fail_rollback_insert() RETURNS trigger AS $f$
		BEGIN
			RAISE EXCEPTION 'chain_test: induced failure recording the rollback commit_log row';
		END;
		$f$ LANGUAGE plpgsql
	`)
	require.NoError(t, err)

	_, err = db.ExecContext(ctx, `
		CREATE TRIGGER chain_test_fail_rollback_insert_trigger
		BEFORE INSERT ON commit_log
		FOR EACH ROW
		WHEN (NEW.table_name = 'swap_events' AND NEW.operation = 'rollback' AND NEW.block_range_start = 4)
		EXECUTE FUNCTION chain_test_fail_rollback_insert()
	`)
	require.NoError(t, err)

	t.Cleanup(func() {
		_, _ = db.ExecContext(context.Background(),
			"DROP TRIGGER IF EXISTS chain_test_fail_rollback_insert_trigger ON commit_log")
		_, _ = db.ExecContext(context.Background(),
			"DROP FUNCTION IF EXISTS chain_test_fail_rollback_insert()")
	})
}

// TestPipeline_ReorgWriteFailureAfterAWriteHaltsCleanly is the fixture
// TestPipeline_ReorgWriteFailureHalts could not provide: a failure inside
// OnBlock's reorg branch that happens *after* MarkOrphaned has genuinely
// written (its UPDATE/DELETE both actually ran, uncommitted, inside this
// transaction), rather than being refused by MarkOrphaned's own guard
// before touching anything.
//
// This is the once-only-ReorgEvent class this project has spent two fix
// rounds on before (see failWithReorgInFlight's doc comment), reached at
// the one point in the transaction nothing in this test suite had
// previously exercised: a downstream statement failing with real,
// uncommitted upstream writes already sitting in the same transaction.
// What must hold is unconditional -- Postgres's own atomicity guarantees
// it regardless of which statement in a transaction fails -- but until this
// test, nothing here actually drove that path and checked.
func TestPipeline_ReorgWriteFailureAfterAWriteHaltsCleanly(t *testing.T) {
	p, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()
	reg := prometheus.NewRegistry()
	m := metrics.NewIndexerMetrics(reg)
	p.SetMetrics(m)

	for n := uint64(1); n <= 5; n++ {
		require.NoError(t, feed(t, p, pipelineBlock(n)))
	}

	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	fetcher.add(fork4)

	// Installed only now, after the canonical chain's own 'append' rows are
	// already recorded -- so it cannot interfere with anything above, and
	// targets exactly the 'rollback' row this reorg (common ancestor 3, so
	// block_range_start = 4) is about to try to write.
	installRollbackInsertFailureTrigger(t, s.DB)

	err := p.OnBlock(ctx, fork5, nil)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrPipelineHalted)
	require.Error(t, p.Halted())

	// The transaction rolled back cleanly. MarkOrphaned's UPDATE and DELETE
	// both genuinely ran inside it -- that is the entire point of this
	// fixture -- but Postgres's atomicity guarantee means neither may
	// survive the abort that followed.
	assert.Equal(t, "canonical", swapStatusFor(t, s, canonicalHash(4)),
		"MarkOrphaned's UPDATE ran but must not survive the transaction's rollback")
	assert.Equal(t, "canonical", swapStatusFor(t, s, canonicalHash(5)),
		"MarkOrphaned's UPDATE ran but must not survive the transaction's rollback")
	assert.Equal(t, canonicalHash(4), blockHashAt(t, s, 4),
		"MarkOrphaned's DELETE ran but must not survive the transaction's rollback")
	assert.Equal(t, canonicalHash(5), blockHashAt(t, s, 5),
		"MarkOrphaned's DELETE ran but must not survive the transaction's rollback")
	assert.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'rollback'"),
		"the row the trigger refused must not exist under any other guise")

	// And the metrics agree with the database: nothing landed, so nothing
	// was counted -- the same after-commit placement
	// TestPipeline_ReorgWriteFailureDoesNotIncrementMetrics proves against a
	// pre-write failure, now proven against a post-write one too.
	for _, bucket := range []string{"0", "1", "2-5", "6-20", "21-64", "65-640", "641+"} {
		assert.Equalf(t, float64(0), testutil.ToFloat64(m.ReorgsDetected.WithLabelValues(bucket)),
			"depth_bucket=%q must read zero: a rollback whose write genuinely started but did not commit must never be counted", bucket)
	}
	assert.Equal(t, float64(0), testutil.ToFloat64(m.RowsOrphaned),
		"RowsOrphaned must stay zero even though MarkOrphaned's UPDATE briefly, really, touched 2 rows inside the aborted transaction")
}

// TestPipeline_BlockRedeliveryIsIdempotent proves a redelivered block (the
// ordinary consequence of a backfill re-fetching a height it already has)
// neither duplicates swap rows nor invents a second version for a write
// that changed nothing. commit_log rows are permanent, so a phantom
// version is not something a later pass could clean up.
func TestPipeline_BlockRedeliveryIsIdempotent(t *testing.T) {
	p, _, s := newTestPipeline(t, 64)
	ctx := context.Background()

	b := pipelineBlock(1)
	logs := []Log{swapLogFor(b, 0), swapLogFor(b, 1)}
	require.NoError(t, p.OnBlock(ctx, b, logs))
	require.NoError(t, p.OnBlock(ctx, b, logs))

	assert.Equal(t, 2, countRows(t, s, "SELECT count(*) FROM swap_events"))
	assert.Equal(t, 1, countRows(t, s,
		"SELECT count(*) FROM commit_log WHERE table_name = 'swap_events' AND operation = 'append'"))

	// One version per block, counting every row that block actually added.
	var affected int
	require.NoError(t, s.DB.QueryRowContext(ctx,
		"SELECT affected_row_count FROM commit_log WHERE operation = 'append'").Scan(&affected))
	assert.Equal(t, 2, affected)
}

// TestPipeline_BlockAndSwapsAreAtomic proves a height can never be
// recorded without the swaps that belong to it. The block row is what
// ResumePoint treats as proof that a height is ingested, so a block row
// committing while its swaps failed would leave a height that looks
// complete but silently lost data — indistinguishable from a block that
// genuinely had no swaps.
//
// The failure is induced with a log that claims to be a Swap but carries a
// truncated payload, which is exactly the class of error the decoder is
// built to refuse rather than skip.
func TestPipeline_BlockAndSwapsAreAtomic(t *testing.T) {
	p, _, s := newTestPipeline(t, 64)
	ctx := context.Background()

	b := pipelineBlock(1)
	bad := swapLogFor(b, 1)
	bad.Data = bad.Data[:96]

	err := p.OnBlock(ctx, b, []Log{swapLogFor(b, 0), bad})
	require.Error(t, err)

	// The same failure with a reorg in flight halts the pipeline (see
	// TestPipeline_DecodeFailureDuringAReorgHalts). With no reorg in flight
	// it must not: nothing has been consumed that a redelivery cannot
	// re-derive, so this is a retryable stall, and halting on it would stop
	// the indexer over one bad log.
	assert.NoError(t, p.Halted())

	assert.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM blocks"),
		"the height must not be recorded as ingested when its swaps did not land")
	assert.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM swap_events"))
	assert.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM commit_log"))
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
	require.NoError(t, restarted.OnBlock(ctx, forkBlock(3, canonicalHash(2)), nil))

	require.Len(t, seen, 1)
	assert.Equal(t, uint64(2), seen[0].CommonAncestor)
	assert.Equal(t, 1, seen[0].Depth)
	assert.Equal(t, 1, countRows(t, s, "SELECT count(*) FROM swap_events WHERE status = 'orphaned'"))
}

// TestPipeline_ResumeSurvivesReorgDeeperThanOneAfterRestart is the
// regression test for a wedge loop. Seeding the detector's ring with a
// single block leaves the ancestor walk able to compare exactly one height
// and nothing below it, so a fork two blocks deep fails with "nothing
// recorded at height N" and halts. That is not an exotic case: a halt is
// itself a common reason to be restarting, so the same head is redelivered
// and halts again, forever, until someone edits the database by hand.
//
// Reseeding a full lookback window of real blocks — which the blocks table
// can supply, parent hashes and all — is what makes the walk work to its
// full depth from the first block after a restart.
func TestPipeline_ResumeSurvivesReorgDeeperThanOneAfterRestart(t *testing.T) {
	p, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()

	for n := uint64(1); n <= 5; n++ {
		require.NoError(t, feed(t, p, pipelineBlock(n)))
	}

	// Restart with an empty ring.
	restarted := NewPipeline(s, NewReorgDetector(fetcher, 64), testLogger())
	n, _, err := restarted.Resume(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(5), n)

	// A fork two blocks deep, arriving as the first head after the restart.
	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	fetcher.add(fork4)

	var seen []ReorgEvent
	restarted.WatchReorgs(func(ev ReorgEvent) { seen = append(seen, ev) })
	require.NoError(t, restarted.OnBlock(ctx, fork5, []Log{swapLogFor(fork5, 0)}))

	require.NoError(t, restarted.Halted(), "a depth-2 reorg after a restart must resolve, not halt")
	require.Len(t, seen, 1)
	assert.Equal(t, uint64(3), seen[0].CommonAncestor)
	assert.Equal(t, 2, seen[0].Depth)
	assert.Equal(t, 2, countRows(t, s, "SELECT count(*) FROM swap_events WHERE status = 'orphaned'"))
}

// TestPipeline_DefaultLookbackAfterRestart drives the default window end to
// end: a restart seeds the ring from the store, then the first head reveals a
// deep fork. 640 blocks deep resolves; one deeper halts and changes nothing.
func TestPipeline_DefaultLookbackAfterRestart(t *testing.T) {
	const tip = 1000
	for _, tc := range []struct {
		depth    uint64
		resolves bool
	}{{640, true}, {641, false}} {
		t.Run(fmt.Sprintf("depth %d", tc.depth), func(t *testing.T) {
			before, fetcher, s := newTestPipeline(t, 0)
			ctx := context.Background()

			// All but the tip is written directly: ingesting it block by block
			// would only make the test slow.
			_, err := s.DB.ExecContext(ctx, `
				INSERT INTO blocks (block_number, block_hash, parent_hash, timestamp)
				SELECT n, '0xh' || n, '0xh' || (n - 1), to_timestamp(1700000000 + n)
				FROM generate_series(1, $1::bigint) n`, tip-1)
			require.NoError(t, err)
			_, _, err = before.Resume(ctx)
			require.NoError(t, err)
			require.NoError(t, feed(t, before, pipelineBlock(tip)))

			restarted := NewPipeline(s, NewReorgDetector(fetcher, 0), testLogger())
			resumeAt, _, err := restarted.Resume(ctx)
			require.NoError(t, err)
			require.Equal(t, uint64(tip), resumeAt)
			var seen []ReorgEvent
			restarted.WatchReorgs(func(ev ReorgEvent) { seen = append(seen, ev) })

			ancestor := tip - tc.depth
			err = restarted.OnBlock(ctx, addFork(fetcher, ancestor, tip+1), nil)

			if !tc.resolves {
				assert.ErrorIs(t, err, ErrPipelineHalted)
				assert.ErrorIs(t, err, ErrNoCommonAncestor)
				assert.Empty(t, seen)
				assert.Equal(t, "canonical", swapStatusFor(t, s, canonicalHash(tip)))
				assert.Equal(t, tip, countRows(t, s, "SELECT count(*) FROM blocks"))
				assert.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'rollback'"))
				return
			}
			require.NoError(t, err)
			require.NoError(t, restarted.Halted())
			require.Len(t, seen, 1)
			assert.Equal(t, ancestor, seen[0].CommonAncestor)
			assert.Equal(t, int(tc.depth), seen[0].Depth)
			assert.Equal(t, "orphaned", swapStatusFor(t, s, canonicalHash(tip)))
			assert.Equal(t, int(ancestor)+1, countRows(t, s, "SELECT count(*) FROM blocks"),
				"the common ancestor and everything below it stay, plus the new head")
		})
	}
}

// TestPipeline_ResumePointIsNotTheMaximumHeight pins the distinction the
// whole crash-recovery story rests on. A committed rollback deletes the
// abandoned fork's block rows and writes the new tip in the same
// transaction, so recorded history reads 1,2,3,_,5'. MAX(block_number) is
// 5 and resuming from it would step over height 4 forever; the end of the
// contiguous run is 3, which is exactly the point from which the new fork
// still needs ingesting.
func TestPipeline_ResumePointIsNotTheMaximumHeight(t *testing.T) {
	p, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()

	for n := uint64(1); n <= 5; n++ {
		require.NoError(t, feed(t, p, pipelineBlock(n)))
	}
	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	fetcher.add(fork4)
	require.NoError(t, p.OnBlock(ctx, fork5, []Log{swapLogFor(fork5, 0)}))

	// The hole the rollback opened up.
	require.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM blocks WHERE block_number = 4"))
	var maxHeight int
	require.NoError(t, s.DB.QueryRowContext(ctx, "SELECT max(block_number) FROM blocks").Scan(&maxHeight))
	require.Equal(t, 5, maxHeight)

	restarted := NewPipeline(s, NewReorgDetector(fetcher, 64), testLogger())
	n, hash, err := restarted.Resume(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(3), n, "resume must land below the hole, not at the maximum height")
	assert.Equal(t, canonicalHash(3), hash)

	// Reporting the resume point is only half the job: Resume must also make
	// its own answer true. Everything above the hole is unverifiable — by
	// definition it links to nothing below — so it is discarded, and the
	// discard is versioned like any other rollback.
	assert.Equal(t, 3, countRows(t, s, "SELECT count(*) FROM blocks"),
		"the fork's tip above the hole must be cleared, not left for ON CONFLICT to preserve")
	assert.Equal(t, "orphaned", swapStatusFor(t, s, fork5.Hash))
	assert.Equal(t, 2, countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'rollback'"))

	var start, end int
	require.NoError(t, s.DB.QueryRowContext(ctx,
		`SELECT block_range_start, block_range_end FROM commit_log
		  WHERE operation = 'rollback' ORDER BY version_id DESC LIMIT 1`).Scan(&start, &end))
	assert.Equal(t, 4, start, "the discarded range begins just above the resume point")
	assert.Equal(t, 5, end)
}

// TestPipeline_ResumeDiscardInvalidatesViewOutput is
// TestPipeline_ResumePointIsNotTheMaximumHeight's setup, plus the second
// wiring point this task adds: Resume's discard of unverifiable history
// above the resume point must invalidate any view_output window computed
// from what it discards, in the same transaction as the discard itself.
//
// Without this, a crash between a discard committing and some future
// refresh pass noticing would leave view_output serving numbers derived
// from a range this store no longer even claims happened -- worse than the
// reorg case, because nothing durable (no ReorgEvent, no observer callback)
// ever announces that this range was discarded.
func TestPipeline_ResumeDiscardInvalidatesViewOutput(t *testing.T) {
	p, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()

	for n := uint64(1); n <= 5; n++ {
		require.NoError(t, feed(t, p, pipelineBlock(n)))
	}
	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	fetcher.add(fork4)
	require.NoError(t, p.OnBlock(ctx, fork5, []Log{swapLogFor(fork5, 0)}))

	// A window computed from fork5's swap -- still canonical at this point,
	// sitting above the hole the reorg's rollback left at height 4 -- is
	// exactly what Resume's discard is about to orphan.
	fork5TS := fork5.Timestamp
	insertViewOutputRow(t, s, "rolling_volume", fork5TS, fork5TS)

	restarted := NewPipeline(s, NewReorgDetector(fetcher, 64), testLogger())
	n, hash, err := restarted.Resume(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(3), n)
	assert.Equal(t, canonicalHash(3), hash)

	assert.Equal(t, "orphaned", swapStatusFor(t, s, fork5.Hash), "the discard itself must still have happened")
	assert.Equal(t, 0, countRows(t, s,
		"SELECT count(*) FROM view_output WHERE view_name = 'rolling_volume' AND window_start = $1", fork5TS),
		"the window computed from fork5's now-discarded swap must be gone")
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

// -----------------------------------------------------------------------
// Crash recovery
// -----------------------------------------------------------------------

// newIndexerOn builds a complete, freshly assembled Indexer against an
// already-open store — a new Ingestor, a new Pipeline and a cold
// ReorgDetector, wired exactly the way NewIndexer wires them in
// production.
//
// This is how the tests below simulate a crash: nothing is mocked and
// nothing is rolled back, the in-memory half of the system is simply
// discarded and rebuilt while the database keeps whatever it had
// committed. That is what a process restart *is*, and it is the only way
// to find out whether recovery really comes from the store or from state a
// crash would have erased.
func newIndexerOn(t *testing.T, s *store.Store, client *fakeRPCClient, fetcher *fakeFetcher) *Indexer {
	t.Helper()
	return NewIndexer(s, client, fetcher, testPoolAddr, 64, testLogger())
}

// serveFork registers a block on both fakes: by number for the ingestor's
// backfill, by hash for the detector's ancestor walk, plus its swap log.
func serveFork(client *fakeRPCClient, fetcher *fakeFetcher, blocks ...*Block) {
	for _, b := range blocks {
		client.addBlock(b)
		client.setLogs(b.Number, swapLogFor(b, 0))
		fetcher.add(b)
	}
}

// ingestCanonical drives blocks 1..to through an indexer, registering each
// on the fake node first.
func ingestCanonical(t *testing.T, ix *Indexer, client *fakeRPCClient, to uint64) {
	t.Helper()
	for n := uint64(1); n <= to; n++ {
		b := pipelineBlock(n)
		client.addBlock(b)
		client.setLogs(n, swapLogFor(b, 0))
		require.NoError(t, ix.Ingestor.processBlock(context.Background(), b))
	}
}

// TestCrashRecovery_AfterReorgCommit_ConvergesWithNoHole kills the process
// at the most dangerous instant in the whole pipeline: immediately after a
// reorg's transaction commits.
//
// At that point the rollback has deleted the abandoned fork's block rows
// and written the new tip, so recorded history has a hole in the middle —
// and every in-memory trace of what to do about it (the detector's ring,
// the ingestor's cursor, the pending rewind) is gone. If recovery depended
// on any of that, the emptied heights would never be fetched again and the
// versioned dataset would be permanently short a block, with nothing able
// to detect it.
func TestCrashRecovery_AfterReorgCommit_ConvergesWithNoHole(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()
	client := newFakeRPCClient()

	first := newIndexerOn(t, s, client, fetcher)
	ingestCanonical(t, first, client, 5)

	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	fork6 := forkBlock(6, fork5.Hash)
	serveFork(client, fetcher, fork4, fork5, fork6)

	require.NoError(t, first.Ingestor.processBlock(ctx, fork5))

	// The dangerous state: committed rollback, hole at height 4, and a
	// rewind sitting in memory that is about to be lost.
	require.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM blocks WHERE block_number = 4"))
	require.Equal(t, 1, countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'rollback'"))

	// --- crash. Everything in memory is discarded; the database is not.
	second := newIndexerOn(t, s, client, fetcher)
	resumeAt, hash, err := second.Pipeline.Resume(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(3), resumeAt, "recovery must start below the hole the rollback left")
	require.Equal(t, canonicalHash(3), hash)
	second.Ingestor.SeedCursor(resumeAt)

	// One head after the restart is enough to converge.
	require.NoError(t, second.Ingestor.processBlock(ctx, fork6))
	require.NoError(t, second.Pipeline.Halted())

	// Two rollbacks: the reorg itself, and the restart discarding the tip it
	// had written above the hole.
	assertConvergedFork(t, ctx, s, 2, fork4, fork5, fork6)
}

// TestCrashRecovery_BeforeReorgCommit_StillDetectsTheReorg kills the
// process just *before* the reorg is written — the other side of the same
// window. Nothing was committed, so recorded history is intact, but the
// restarted detector has a cold ring and the fork is two blocks deep. It
// must still be recognised as a reorg rather than accepted as a clean
// extension, which is only possible because the ring is reseeded from real
// stored history rather than from a single row.
func TestCrashRecovery_BeforeReorgCommit_StillDetectsTheReorg(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()
	client := newFakeRPCClient()

	first := newIndexerOn(t, s, client, fetcher)
	ingestCanonical(t, first, client, 5)

	// --- crash before the fork is ever delivered.
	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	fork6 := forkBlock(6, fork5.Hash)
	serveFork(client, fetcher, fork4, fork5, fork6)

	second := newIndexerOn(t, s, client, fetcher)
	resumeAt, _, err := second.Pipeline.Resume(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(5), resumeAt, "history has no holes, so recovery resumes at the tip")
	second.Ingestor.SeedCursor(resumeAt)

	var seen []ReorgEvent
	second.Pipeline.WatchReorgs(func(ev ReorgEvent) { seen = append(seen, ev) })

	require.NoError(t, second.Ingestor.processBlock(ctx, fork5))
	require.Len(t, seen, 1, "a depth-2 fork must be detected on the first head after a restart")
	assert.Equal(t, uint64(3), seen[0].CommonAncestor)
	assert.Equal(t, 2, seen[0].Depth)

	require.NoError(t, second.Ingestor.processBlock(ctx, fork6))
	require.NoError(t, second.Pipeline.Halted())

	// The restart found no hole, so it discarded nothing: one reorg, one
	// rollback version.
	assertConvergedFork(t, ctx, s, 1, fork4, fork5, fork6)
}

// TestCrashRecovery_InterruptedBackfill_LeavesNoPermanentHole crashes in
// the middle of the re-ingestion itself. A node that cannot yet serve a
// height on the new fork is the normal condition right after a reorg, so a
// backfill failing partway is expected rather than exotic — and the rewind
// that requested it lives in memory, so a restart erases it.
//
// Recorded history has to carry the request instead: the hole in blocks is
// itself the durable record of what still needs fetching.
func TestCrashRecovery_InterruptedBackfill_LeavesNoPermanentHole(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()
	client := newFakeRPCClient()

	first := newIndexerOn(t, s, client, fetcher)
	ingestCanonical(t, first, client, 5)

	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	fork6 := forkBlock(6, fork5.Hash)
	fetcher.add(fork4)
	client.addBlock(fork5)
	client.setLogs(5, swapLogFor(fork5, 0))
	require.NoError(t, first.Ingestor.processBlock(ctx, fork5))

	// The node has not caught up: it has dropped the old block 4 and does
	// not yet have the fork's replacement, so the backfill the rewind
	// asked for fails.
	client.removeBlock(4)
	client.addBlock(fork6)
	client.setLogs(6, swapLogFor(fork6, 0))
	require.Error(t, first.Ingestor.processBlock(ctx, fork6),
		"backfilling a height the node cannot serve must fail loudly")
	require.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM blocks WHERE block_number = 4"))

	// --- crash mid-recovery, losing the pending rewind entirely.
	serveFork(client, fetcher, fork4, fork5, fork6)

	second := newIndexerOn(t, s, client, fetcher)
	resumeAt, _, err := second.Pipeline.Resume(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(3), resumeAt)
	second.Ingestor.SeedCursor(resumeAt)

	require.NoError(t, second.Ingestor.processBlock(ctx, fork6))
	assertConvergedFork(t, ctx, s, 2, fork4, fork5, fork6)
}

// TestCrashRecovery_ReorgThenCrashThenTheOriginalChainWins is the reviewer's
// first probe for Critical 1, and it needs no misbehaving node: every block
// it serves is real, correctly linked, and served by height only after that
// height is genuinely canonical.
//
// The sequence is reorg → crash → reorg back. A committed rollback leaves
// history as 1,2,3,_,5b: a hole at 4 and the fork's block above it.
// ResumePoint answers 3, which *declares* everything above 3 un-ingested —
// but nothing makes that true. So when the original chain wins and is
// re-ingested, height 5's re-append hits AppendBlock's
// ON CONFLICT (block_number) DO NOTHING and the abandoned fork's row
// survives forever, wedged between two blocks of the chain that beat it.
// Nothing else ever writes blocks, so no later pass can dislodge it.
//
// The damage is invisible to every check the codebase had: there is no gap
// in block_number, no reorg is detected, no rollback is recorded and the
// pipeline does not halt. Only asking whether adjacent rows actually *link*
// reveals it — hence nonLinkingPairs.
func TestCrashRecovery_ReorgThenCrashThenTheOriginalChainWins(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()
	client := newFakeRPCClient()

	first := newIndexerOn(t, s, client, fetcher)
	ingestCanonical(t, first, client, 5)

	// A fork rooted at 3 replaces heights 4 and 5, and its tip commits.
	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	fetcher.add(fork4)
	client.addBlock(fork5)
	client.setLogs(5, swapLogFor(fork5, 0))
	require.NoError(t, first.Ingestor.processBlock(ctx, fork5))

	require.Equal(t, "", blockHashAt(t, s, 4), "the rollback left a hole at height 4")
	require.Equal(t, fork5.Hash, blockHashAt(t, s, 5), "and the fork's tip above it")

	// --- crash. The fork loses; the node serves the original chain again
	// and extends it to height 6.
	for n := uint64(4); n <= 6; n++ {
		b := pipelineBlock(n)
		client.addBlock(b)
		client.setLogs(n, swapLogFor(b, 0))
		fetcher.add(b)
	}

	second := newIndexerOn(t, s, client, fetcher)
	resumeAt, _, err := second.Pipeline.Resume(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(3), resumeAt)
	second.Ingestor.SeedCursor(resumeAt)

	require.NoError(t, second.Ingestor.processBlock(ctx, pipelineBlock(6)))
	require.NoError(t, second.Pipeline.Halted())

	// Recorded history must be one chain, not two spliced together.
	assert.Equal(t, 0, nonLinkingPairs(t, s),
		"every recorded block must be the parent of the one above it")
	assert.Equal(t, canonicalHash(4), blockHashAt(t, s, 4))
	assert.Equal(t, canonicalHash(5), blockHashAt(t, s, 5),
		"the abandoned fork's row must have been cleared, not left for ON CONFLICT to preserve")
	assert.Equal(t, canonicalHash(6), blockHashAt(t, s, 6))

	// And the swap rows must agree with it: the chain that won is canonical,
	// the chain that lost is orphaned, one canonical row per height.
	assert.Equal(t, "canonical", swapStatusFor(t, s, canonicalHash(4)))
	assert.Equal(t, "canonical", swapStatusFor(t, s, canonicalHash(5)))
	assert.Equal(t, "orphaned", swapStatusFor(t, s, fork5.Hash))
	assert.Equal(t, 6, countRows(t, s, "SELECT count(*) FROM swap_events WHERE status = 'canonical'"))
	assert.Equal(t, 6, countRows(t, s,
		"SELECT count(DISTINCT block_number) FROM swap_events WHERE status = 'canonical'"),
		"no height may hold two canonical rows from two different forks")

	// Two chain revisions were rolled back — the fork replacing 4,5, and the
	// recovery discarding what that fork left above the hole — so two
	// rollback rows. Never fewer: a rollback that happens with no row to
	// describe it is a write the ledger's history cannot account for.
	assert.Equal(t, 2, countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'rollback'"))
}

// TestCrashRecovery_ReorgThenCrashThenADifferentFork is the reviewer's
// second probe for Critical 1: the same reorg → crash, but a *third* chain
// wins instead of the original one.
//
// It is the sharper version of the first probe, because the surviving stale
// row is then a block on neither of the chains that exist — and because two
// separate reorgs end up sharing a single commit_log rollback row, which
// breaks the "exactly one rollback row per reorg" rule outright.
func TestCrashRecovery_ReorgThenCrashThenADifferentFork(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()
	client := newFakeRPCClient()

	first := newIndexerOn(t, s, client, fetcher)
	ingestCanonical(t, first, client, 5)

	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	fetcher.add(fork4)
	client.addBlock(fork5)
	client.setLogs(5, swapLogFor(fork5, 0))
	require.NoError(t, first.Ingestor.processBlock(ctx, fork5))
	require.Equal(t, fork5.Hash, blockHashAt(t, s, 5))

	// --- crash. A second fork, also rooted at 3, wins instead.
	alt4 := altForkBlock(4, canonicalHash(3))
	alt5 := altForkBlock(5, alt4.Hash)
	alt6 := altForkBlock(6, alt5.Hash)
	serveFork(client, fetcher, alt4, alt5, alt6)

	second := newIndexerOn(t, s, client, fetcher)
	resumeAt, _, err := second.Pipeline.Resume(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(3), resumeAt)
	second.Ingestor.SeedCursor(resumeAt)

	require.NoError(t, second.Ingestor.processBlock(ctx, alt6))
	require.NoError(t, second.Pipeline.Halted())

	assert.Equal(t, 0, nonLinkingPairs(t, s))
	assert.Equal(t, alt4.Hash, blockHashAt(t, s, 4))
	assert.Equal(t, alt5.Hash, blockHashAt(t, s, 5),
		"height 5 must not keep a block belonging to neither surviving chain")
	assert.Equal(t, alt6.Hash, blockHashAt(t, s, 6))

	assert.Equal(t, "orphaned", swapStatusFor(t, s, canonicalHash(4)))
	assert.Equal(t, "orphaned", swapStatusFor(t, s, canonicalHash(5)))
	assert.Equal(t, "orphaned", swapStatusFor(t, s, fork5.Hash))
	assert.Equal(t, "canonical", swapStatusFor(t, s, alt5.Hash))
	assert.Equal(t, 1, countRows(t, s,
		"SELECT count(*) FROM swap_events WHERE block_number = 5 AND status = 'canonical'"),
		"two forks' rows at one height must not both be canonical")

	assert.Equal(t, 2, countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'rollback'"),
		"two reorgs must not share one rollback row")
}

// TestIngestor_ReorgDuringABackfillDoesNotDiscardItsRewind is the probe for
// silent, permanent data loss on a well-behaved node with no crash.
//
// A backfill dispatches several heights in one processBlock call, and any
// one of those dispatches can resolve a reorg — the node is entitled to
// serve height 6 from the chain that was canonical when it was asked, and
// height 7 from the chain that replaced it a moment later. Resolving that
// reorg deletes the blocks rows it abandoned (here, the height 6 the same
// loop had just written) and fires RewindTo so they get re-fetched.
//
// The rewind was then thrown away by the very loop that caused it, because
// the clear at the end of the backfill did not distinguish "the request
// this loop set out to satisfy" from "a request that arrived while it was
// running". The result passes every check the system has: processBlock
// returns nil, nothing halts, and blocks has no non-linking pair — because
// the missing height leaves no pair to compare. The cursor has advanced
// past it, so no later head looks back, and only a restart would notice.
//
// CheckDescendant cannot catch this one: when height 6 is dispatched
// nothing is recorded at 7 yet, so there is no assertion to contradict.
func TestIngestor_ReorgDuringABackfillDoesNotDiscardItsRewind(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()
	client := newFakeRPCClient()

	ix := newIndexerOn(t, s, client, fetcher)
	ingestCanonical(t, ix, client, 5)

	// The fork rooted at 5. The node still answers height 6 with the
	// original chain's block — correct at the instant it is asked — and
	// answers 7 and up from the fork, which is what makes the reorg surface
	// in the middle of the backfill rather than at its head.
	fork6 := forkBlock(6, canonicalHash(5))
	fork7 := forkBlock(7, fork6.Hash)
	fork8 := forkBlock(8, fork7.Hash)
	fork9 := forkBlock(9, fork8.Hash)
	fork10 := forkBlock(10, fork9.Hash)

	client.addBlock(pipelineBlock(6))
	client.setLogs(6, swapLogFor(pipelineBlock(6), 0))
	fetcher.add(fork6) // the detector reaches 6b by hash during the walk
	for _, b := range []*Block{fork7, fork8, fork9} {
		client.addBlock(b)
		client.setLogs(b.Number, swapLogFor(b, 0))
	}

	// Head 9b, with 6, 7, 8 to backfill first.
	require.NoError(t, ix.Ingestor.processBlock(ctx, fork9))
	require.NoError(t, ix.Pipeline.Halted())

	// The reorg was resolved correctly, which is what makes the hole it
	// left so quiet: height 6 is simply absent.
	require.Equal(t, "", blockHashAt(t, s, 6), "the rollback deleted the height the backfill had just written")
	require.Equal(t, 0, nonLinkingPairs(t, s), "a missing height leaves no pair to contradict anything")
	assert.True(t, ix.Ingestor.hasRewind,
		"the reorg's rewind must survive the backfill that caused it")

	// The node has now caught up and serves the fork at height 6 too. The
	// next head must refill the hole rather than stepping over it.
	client.addBlock(fork6)
	client.setLogs(6, swapLogFor(fork6, 0))
	client.addBlock(fork10)
	client.setLogs(10, swapLogFor(fork10, 0))
	require.NoError(t, ix.Ingestor.processBlock(ctx, fork10))

	assert.Equal(t, fork6.Hash, blockHashAt(t, s, 6), "height 6 must be re-fetched on the new fork")
	assert.Equal(t, 0, nonLinkingPairs(t, s))
	assert.Equal(t, 0, countRows(t, s,
		"SELECT count(*) FROM blocks b WHERE b.block_number < (SELECT max(block_number) FROM blocks)"+
			" AND NOT EXISTS (SELECT 1 FROM blocks n WHERE n.block_number = b.block_number + 1)"),
		"recorded history must have no gaps")
	assert.Equal(t, 1, countRows(t, s,
		"SELECT count(*) FROM swap_events WHERE block_number = 6 AND status = 'canonical'"),
		"height 6's swaps must not be lost")
	assert.NoError(t, ix.Pipeline.Halted())
}

// TestPipeline_ResumeIsIdempotent is the regression test for a version
// history that grew on every restart.
//
// The discard orphans swap rows rather than deleting them — swap_events is
// append-only — so after it has run, those relabelled rows are all that
// remains above the resume point. A recovery that asked "is anything
// *recorded* up there" therefore kept answering yes forever: every restart
// re-orphaned an already-orphaned range and wrote another `rollback`
// commit_log row for a rollback that did not happen. commit_log rows are
// permanent and never modified, so that pollution is unbounded and
// unrepairable — and restarts are not rare, since a halt or an RPC outage
// causes one.
//
// Five restarts, no ingestion between them: the first discards, the rest
// must find nothing to do.
func TestPipeline_ResumeIsIdempotent(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()
	client := newFakeRPCClient()

	first := newIndexerOn(t, s, client, fetcher)
	ingestCanonical(t, first, client, 5)

	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	fetcher.add(fork4)
	client.addBlock(fork5)
	client.setLogs(5, swapLogFor(fork5, 0))
	require.NoError(t, first.Ingestor.processBlock(ctx, fork5))

	// Restart #1: history is 1,2,3,_,5b, so there is real work to do.
	restarted := NewPipeline(s, NewReorgDetector(fetcher, 64), testLogger())
	n, _, err := restarted.Resume(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(3), n)

	afterFirst := commitLogSnapshot(t, s)
	require.Equal(t, 2, countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'rollback'"),
		"the reorg's rollback, plus the one restart that had something to discard")

	// Restarts #2-#5, with nothing ingested in between. Each one must be a
	// no-op against a version history that is permanent.
	for i := 2; i <= 5; i++ {
		again := NewPipeline(s, NewReorgDetector(fetcher, 64), testLogger())
		n, _, err := again.Resume(ctx)
		require.NoError(t, err)
		require.Equal(t, uint64(3), n, "restart #%d must still resume below the hole", i)
		assert.Equal(t, afterFirst, commitLogSnapshot(t, s),
			"restart #%d wrote a commit_log row describing a rollback that did not happen", i)
	}
}

// commitLogSnapshot renders the whole version history as text, so a test
// can assert it is *unchanged* rather than merely the same length — a
// phantom row and a missing real one would cancel out in a count.
func commitLogSnapshot(t *testing.T, s *store.Store) string {
	t.Helper()
	rows, err := s.DB.QueryContext(context.Background(),
		`SELECT version_id, operation, block_range_start, block_range_end, affected_row_count
		   FROM commit_log ORDER BY version_id`)
	require.NoError(t, err)
	defer rows.Close()

	var out strings.Builder
	for rows.Next() {
		var id int64
		var op string
		var start, end sql.NullInt64
		var affected int
		require.NoError(t, rows.Scan(&id, &op, &start, &end, &affected))
		fmt.Fprintf(&out, "v%d:%s[%d-%d]x%d\n", id, op, start.Int64, end.Int64, affected)
	}
	require.NoError(t, rows.Err())
	return out.String()
}

// TestPipeline_RestoringAnOrphanedRowIsNotVersionedAsAnAppend pins what a
// re-adopted fork does to the version history.
//
// A restore puts a row this index already held back to canonical. It is not
// an append, and recording it as one makes anything replaying commit_log to
// reconstruct appended-row counts count that height's rows twice — the
// original append plus a second one for the same rows.
//
// It gets no version row of its own today, because commit_log's CHECK
// constraint allows only append/rollback/schema_change and adding a value
// is a schema change. So this test asserts the honest half: the ledger is
// silent about the restore rather than lying about it.
func TestPipeline_RestoringAnOrphanedRowIsNotVersionedAsAnAppend(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()
	client := newFakeRPCClient()

	first := newIndexerOn(t, s, client, fetcher)
	ingestCanonical(t, first, client, 5)

	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	fetcher.add(fork4)
	client.addBlock(fork5)
	client.setLogs(5, swapLogFor(fork5, 0))
	require.NoError(t, first.Ingestor.processBlock(ctx, fork5))
	require.Equal(t, "orphaned", swapStatusFor(t, s, canonicalHash(4)))

	// --- crash. The original chain wins again, so heights 4 and 5 are
	// re-ingested under the very block hashes that were orphaned.
	for n := uint64(4); n <= 6; n++ {
		b := pipelineBlock(n)
		client.addBlock(b)
		client.setLogs(n, swapLogFor(b, 0))
	}
	second := newIndexerOn(t, s, client, fetcher)
	resumeAt, _, err := second.Pipeline.Resume(ctx)
	require.NoError(t, err)
	second.Ingestor.SeedCursor(resumeAt)

	const appendsAt45 = "SELECT count(*) FROM commit_log WHERE operation = 'append' AND block_range_start IN (4, 5)"
	appendsBefore := countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'append'")
	at45Before := countRows(t, s, appendsAt45)

	require.NoError(t, second.Ingestor.processBlock(ctx, pipelineBlock(6)))

	require.Equal(t, "canonical", swapStatusFor(t, s, canonicalHash(4)), "the row was restored")
	require.Equal(t, "canonical", swapStatusFor(t, s, canonicalHash(5)))

	// Only height 6 was genuinely appended; 4 and 5 were restorations.
	assert.Equal(t, appendsBefore+1,
		countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'append'"),
		"a restore must not be recorded as an append")
	assert.Equal(t, at45Before, countRows(t, s, appendsAt45),
		"heights 4 and 5 already had their append versions; a second one would double-count their rows")

	// The one genuine append describes exactly the height that was new.
	var start, affected int
	require.NoError(t, s.DB.QueryRowContext(ctx,
		`SELECT block_range_start, affected_row_count FROM commit_log
		  WHERE operation = 'append' ORDER BY version_id DESC LIMIT 1`).Scan(&start, &affected))
	assert.Equal(t, 6, start)
	assert.Equal(t, 1, affected)
}

// replayCommitLog walks the version history in order and returns both the
// sequence of operations and the number of canonical swap rows the log says
// should exist.
//
// This is what commit_log is *for*: replaying it in version_id order has to
// reconstruct true state. Each operation moves the canonical row count by
// its own recorded count — an append adds rows that did not exist, a
// rollback takes rows out of canonical, and a restore puts back rows that
// were already stored. Folding restores into appends is what breaks it:
// the arithmetic still balances, but the log then claims rows were appended
// that the ledger already held, so anything reconstructing appended-row
// counts per height double-counts them.
func replayCommitLog(t *testing.T, s *store.Store) (ops []string, canonical int) {
	t.Helper()
	rows, err := s.DB.QueryContext(context.Background(),
		"SELECT operation, affected_row_count FROM commit_log ORDER BY version_id")
	require.NoError(t, err)
	defer rows.Close()

	for rows.Next() {
		var op string
		var n int
		require.NoError(t, rows.Scan(&op, &n))
		ops = append(ops, op)
		switch op {
		case "append", "restore":
			canonical += n
		case "rollback":
			canonical -= n
		default:
			t.Fatalf("replay does not know how to apply operation %q", op)
		}
	}
	require.NoError(t, rows.Err())
	return ops, canonical
}

// TestPipeline_CommitLogReplaysToTrueStateAcrossAReAdoption is the test the
// 'restore' operation exists for.
//
// It drives the full shape — five canonical blocks, a reorg that orphans
// two of them, a crash, and the original chain winning again so those exact
// rows are re-adopted — and then replays commit_log from scratch and checks
// the answer against the database. That is the promise the version history
// makes, and a re-adoption is the case where it is easiest to break: the
// restored rows are neither new (so they are not appends) nor gone (so no
// rollback describes them), and a log that omits them or mislabels them
// reconstructs a row count that the table itself contradicts.
func TestPipeline_CommitLogReplaysToTrueStateAcrossAReAdoption(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()
	client := newFakeRPCClient()

	first := newIndexerOn(t, s, client, fetcher)
	ingestCanonical(t, first, client, 5)

	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	fetcher.add(fork4)
	client.addBlock(fork5)
	client.setLogs(5, swapLogFor(fork5, 0))
	require.NoError(t, first.Ingestor.processBlock(ctx, fork5))

	// --- crash. The original chain wins and extends to 6, so heights 4 and
	// 5 come back under the very block hashes that were orphaned.
	for n := uint64(4); n <= 6; n++ {
		b := pipelineBlock(n)
		client.addBlock(b)
		client.setLogs(n, swapLogFor(b, 0))
	}
	second := newIndexerOn(t, s, client, fetcher)
	resumeAt, _, err := second.Pipeline.Resume(ctx)
	require.NoError(t, err)
	second.Ingestor.SeedCursor(resumeAt)
	require.NoError(t, second.Ingestor.processBlock(ctx, pipelineBlock(6)))
	require.NoError(t, second.Pipeline.Halted())

	ops, replayed := replayCommitLog(t, s)

	// Every write the ledger made, in order: five appends, the reorg's
	// rollback, the fork tip's append, the restart's discard, the two
	// re-adoptions, and the one genuinely new height.
	assert.Equal(t, []string{
		"append", "append", "append", "append", "append",
		"rollback", "append",
		"rollback", "restore", "restore", "append",
	}, ops)

	actual := countRows(t, s, "SELECT count(*) FROM swap_events WHERE status = 'canonical'")
	assert.Equal(t, actual, replayed,
		"replaying commit_log must reconstruct the canonical row count the table actually holds")
	assert.Equal(t, 6, actual)

	// And the restores describe the heights that were re-adopted, with a
	// truthful count each.
	var restoreHeights []int
	restoreRows, err := s.DB.QueryContext(ctx,
		"SELECT block_range_start, affected_row_count FROM commit_log WHERE operation = 'restore' ORDER BY version_id")
	require.NoError(t, err)
	defer restoreRows.Close()
	for restoreRows.Next() {
		var height, n int
		require.NoError(t, restoreRows.Scan(&height, &n))
		assert.Equal(t, 1, n, "height %d restored one row", height)
		restoreHeights = append(restoreHeights, height)
	}
	require.NoError(t, restoreRows.Err())
	assert.Equal(t, []int{4, 5}, restoreHeights)
}

// onRecordHandler is a slog.Handler that runs fn for every record whose
// message matches, so a test can observe *when* a log line is emitted
// relative to other work rather than only that it was.
type onRecordHandler struct {
	msg string
	fn  func(slog.Record)
}

func (h *onRecordHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *onRecordHandler) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h *onRecordHandler) WithGroup(string) slog.Handler            { return h }
func (h *onRecordHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Message == h.msg {
		h.fn(r)
	}
	return nil
}

// TestPipeline_RestoreIsLoggedOnlyAfterItCommits proves the operator log
// does not claim a change the database has not accepted.
//
// Emitted inside the transaction, the line announced "rows=N restored"
// while the write could still roll back — a durable-sounding claim about
// something that might never happen, in the one channel an operator
// actually reads.
//
// The test does not take the code's word for the ordering. When the line
// fires it queries the database over a *different* connection: an
// uncommitted insert is invisible there under READ COMMITTED, so seeing the
// restore's commit_log row is proof the transaction had already committed.
func TestPipeline_RestoreIsLoggedOnlyAfterItCommits(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()
	client := newFakeRPCClient()

	first := newIndexerOn(t, s, client, fetcher)
	ingestCanonical(t, first, client, 5)

	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	fetcher.add(fork4)
	client.addBlock(fork5)
	client.setLogs(5, swapLogFor(fork5, 0))
	require.NoError(t, first.Ingestor.processBlock(ctx, fork5))

	// A restarted pipeline that logs through the observer.
	var seenAtLogTime []int
	logger := slog.New(&onRecordHandler{
		msg: "restored orphaned swap rows to canonical",
		fn: func(slog.Record) {
			seenAtLogTime = append(seenAtLogTime, countRows(t, s,
				"SELECT count(*) FROM commit_log WHERE operation = 'restore'"))
		},
	})

	restarted := NewPipeline(s, NewReorgDetector(fetcher, 64), logger)
	resumeAt, _, err := restarted.Resume(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(3), resumeAt)

	// Re-adopt height 4 under the block hash the rollback orphaned.
	b := pipelineBlock(4)
	require.NoError(t, restarted.OnBlock(ctx, b, []Log{swapLogFor(b, 0)}))

	require.Len(t, seenAtLogTime, 1, "the restore must be logged exactly once")
	assert.Equal(t, 1, seenAtLogTime[0],
		"the restore's version row must already be visible to another connection when the line is logged")
}

// TestPipeline_RejectsANilBlock covers a panic rather than a wrong answer.
// Every path through OnBlock reads b.Number — including the error paths, so
// a nil block would have crashed while formatting the very error meant to
// report it. Unreachable from the ingestor today, which is exactly why it
// needs pinning rather than assuming.
func TestPipeline_RejectsANilBlock(t *testing.T) {
	p, _, s := newTestPipeline(t, 64)

	err := p.OnBlock(context.Background(), nil, nil)
	require.Error(t, err)
	assert.NoError(t, p.Halted(), "a bad call is not an index-consistency failure")
	assert.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM blocks"))
}

// TestPipeline_ResumeRefusesWhenHalted proves recovery obeys the halt like
// every other write path.
//
// Resume writes: its discard orphans rows and records a version. A halted
// pipeline is one whose index can no longer be proven consistent, so having
// recovery decide what to throw away on the strength of that index is the
// one thing that must not happen next.
func TestPipeline_ResumeRefusesWhenHalted(t *testing.T) {
	p, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()

	for n := uint64(1); n <= 5; n++ {
		require.NoError(t, feed(t, p, pipelineBlock(n)))
	}
	// A hole, so there is something a discard would act on.
	_, err := s.DB.ExecContext(ctx, "DELETE FROM blocks WHERE block_number = 4")
	require.NoError(t, err)

	halted := NewPipeline(s, NewReorgDetector(fetcher, 64), testLogger())
	halted.halt(errors.New("index consistency cannot be proven"))

	_, _, err = halted.Resume(ctx)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrPipelineHalted)

	assert.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'rollback'"),
		"a halted pipeline must not discard anything")
	assert.Equal(t, "canonical", swapStatusFor(t, s, canonicalHash(5)))
}

// TestPipeline_StaleBlockByNumberIsRejected is the probe for the hole the
// un-orphaning opened up.
//
// The ingestor's gap backfill has to ask for blocks by *number*
// (BlockByNumber), and a peer that has not yet applied a reorg answers with
// the block it used to have at that height. Nothing in the arriving block
// reveals it: its own parent link names a perfectly valid ancestor one
// height below, so the ancestor check sees no conflict.
//
// Under ON CONFLICT DO NOTHING that cost a non-linking blocks table — bad,
// but metadata. Once re-delivery under a block hash restores an orphaned
// row to canonical, the same stale answer resurrects the losing fork's
// trade as canonical and records it in commit_log as a fresh append. So the
// guard that used to be optional is load-bearing: what the chain already
// asserts at a height (via the parent link of the block recorded above it)
// has to be checked before a by-number answer is believed.
func TestPipeline_StaleBlockByNumberIsRejected(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()
	client := newFakeRPCClient()

	ix := newIndexerOn(t, s, client, fetcher)
	ingestCanonical(t, ix, client, 5)

	// A depth-2 fork replaces heights 4 and 5. blocks becomes 1,2,3,_,5b
	// and the swaps at 0xh4/0xh5 are orphaned.
	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	fork6 := forkBlock(6, fork5.Hash)
	fetcher.add(fork4)
	client.addBlock(fork5)
	client.setLogs(5, swapLogFor(fork5, 0))
	require.NoError(t, ix.Ingestor.processBlock(ctx, fork5))
	require.Equal(t, "orphaned", swapStatusFor(t, s, canonicalHash(4)))

	before := commitLogSnapshot(t, s)

	// The lagging peer: height 4 still answers with the abandoned 0xh4,
	// while the new head 6b is on the fork. The rewind makes the ingestor
	// backfill height 4, which is where the stale answer arrives.
	client.addBlock(pipelineBlock(4))
	client.setLogs(4, swapLogFor(pipelineBlock(4), 0))
	client.addBlock(fork6)
	client.setLogs(6, swapLogFor(fork6, 0))

	err := ix.Ingestor.processBlock(ctx, fork6)
	require.Error(t, err, "a by-number answer that contradicts recorded history must be refused")
	assert.ErrorIs(t, err, ErrStaleBlock)
	assert.NotErrorIs(t, err, ErrPipelineHalted,
		"a lagging peer is transient: the next head asks again")
	assert.NoError(t, ix.Pipeline.Halted())

	// Nothing of the abandoned fork was resurrected, and nothing was
	// recorded about it.
	assert.Equal(t, "orphaned", swapStatusFor(t, s, canonicalHash(4)),
		"the losing fork's trade must not be served as canonical again")
	assert.Equal(t, "", blockHashAt(t, s, 4), "the stale block must not occupy height 4")
	assert.Equal(t, 0, nonLinkingPairs(t, s))
	assert.Equal(t, before, commitLogSnapshot(t, s),
		"an un-orphaning that never happened must not be versioned as an append")

	// Once the peer catches up, the very same retry path converges.
	client.addBlock(fork4)
	client.setLogs(4, swapLogFor(fork4, 0))
	require.NoError(t, ix.Ingestor.processBlock(ctx, fork6))
	assert.Equal(t, fork4.Hash, blockHashAt(t, s, 4))
	assert.Equal(t, 0, nonLinkingPairs(t, s))
	assert.NoError(t, ix.Pipeline.Halted())
}

// TestPipeline_ResumeHaltsWhenTheRangeToClearIsFinalized covers the one
// state recovery cannot resolve on its own. A hole below finalized data
// means the range that must be cleared contains rows the chain has promised
// are permanent: orphaning across it is forbidden, and skipping it would
// leave a silent gap.
//
// Without the halt this failed identically on every restart with nothing
// but an exit code to show for it. Halting fires the operator hook, which
// is the only channel that reaches a human.
func TestPipeline_ResumeHaltsWhenTheRangeToClearIsFinalized(t *testing.T) {
	p, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()

	for n := uint64(1); n <= 5; n++ {
		require.NoError(t, feed(t, p, pipelineBlock(n)))
	}
	// A hole at 4, with a finalized row above it.
	_, err := s.DB.ExecContext(ctx, "DELETE FROM blocks WHERE block_number = 4")
	require.NoError(t, err)
	_, err = s.DB.ExecContext(ctx,
		"UPDATE swap_events SET confidence = 'finalized' WHERE block_number = 5")
	require.NoError(t, err)

	restarted := NewPipeline(s, NewReorgDetector(fetcher, 64), testLogger())
	var halted []error
	restarted.OnHalt(func(err error) { halted = append(halted, err) })

	_, _, err = restarted.Resume(ctx)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrPipelineHalted)
	assert.ErrorIs(t, err, store.ErrFinalizedInRange)
	require.Len(t, halted, 1, "an unresolvable recovery must reach the operator, not just the exit code")

	// Nothing touched: the finalized row is intact and no version was
	// recorded for a rollback that could not happen.
	assert.Equal(t, "canonical", swapStatusFor(t, s, canonicalHash(5)))
	assert.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'rollback'"))
}

// TestPipeline_DecodeFailureDuringAReorgHalts is the reviewer's probe for
// Critical 2. Decoding moved ahead of the transaction so a block is never
// half-written — correct in itself, but it opened a window between
// CheckAncestor *consuming* the once-only ReorgEvent (ring pruned, block
// recorded) and the transaction that would persist it. A decode error
// returning a plain error in that window discards the reorg permanently:
// the detector will never produce it again, so the next head is appended
// onto an index that still calls the abandoned fork canonical, with no
// rollback, no halt and nothing left to notice.
//
// One malformed log is enough. The rule the fix applies is therefore not
// about decoding: while a reorg is in flight, every exit that does not
// persist it halts.
func TestPipeline_DecodeFailureDuringAReorgHalts(t *testing.T) {
	p, fetcher, s := newTestPipeline(t, 64)
	ctx := context.Background()

	for n := uint64(1); n <= 5; n++ {
		require.NoError(t, feed(t, p, pipelineBlock(n)))
	}

	fork4 := forkBlock(4, canonicalHash(3))
	fork5 := forkBlock(5, fork4.Hash)
	fork6 := forkBlock(6, fork5.Hash)
	fetcher.add(fork4)

	var halted []error
	p.OnHalt(func(err error) { halted = append(halted, err) })

	// The reorg head carries one Swap log with a truncated payload.
	bad := swapLogFor(fork5, 0)
	bad.Data = bad.Data[:96]

	err := p.OnBlock(ctx, fork5, []Log{bad})
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrPipelineHalted,
		"a reorg that cannot be persisted is not something the next head can fix")
	require.Error(t, p.Halted())
	require.Len(t, halted, 1, "the operator hook must fire")

	// The next head arrives perfectly well-formed. It must be refused, not
	// indexed on top of a reorg that was silently thrown away.
	assert.ErrorIs(t, p.OnBlock(ctx, fork6, []Log{swapLogFor(fork6, 0)}), ErrPipelineHalted)

	assert.Equal(t, 5, countRows(t, s, "SELECT count(*) FROM blocks"))
	assert.Equal(t, "", blockHashAt(t, s, 6), "nothing may be written while halted")
	assert.Equal(t, 0, nonLinkingPairs(t, s))
	assert.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'rollback'"))
	assert.Equal(t, 0, countRows(t, s, "SELECT count(*) FROM swap_events WHERE status = 'orphaned'"))
}

// assertConvergedFork checks the end state every crash-recovery test above
// must reach: blocks 1..6 all present and contiguous, heights 4..6 holding
// the new fork's blocks, one canonical swap per height, and the two
// replaced swaps kept as orphaned history.
//
// wantRollbacks is a parameter rather than a constant because recovery
// itself performs a rollback. A restart that finds a hole discards
// everything above it — the correct-but-unverifiable tip a committed
// reorg wrote — and records that as its own version, so those runs show
// two rollback rows for one reorg. A restart that finds no hole discards
// nothing and shows one. Passing the number in per test is what keeps this
// helper from quietly accepting either.
func assertConvergedFork(t *testing.T, ctx context.Context, s *store.Store, wantRollbacks int, fork4, fork5, fork6 *Block) {
	t.Helper()

	assert.Equal(t, 6, countRows(t, s, "SELECT count(*) FROM blocks"), "no permanent hole in blocks")
	for _, b := range []*Block{fork4, fork5, fork6} {
		var got string
		require.NoError(t, s.DB.QueryRowContext(ctx,
			"SELECT block_hash FROM blocks WHERE block_number = $1", b.Number).Scan(&got))
		assert.Equal(t, b.Hash, got, "height %d must hold the new fork's block", b.Number)
	}

	// Contiguity is the property recovery depends on, so assert it
	// directly rather than inferring it from a row count.
	assert.Equal(t, 0, countRows(t, s,
		"SELECT count(*) FROM blocks b"+
			" WHERE b.block_number < (SELECT max(block_number) FROM blocks)"+
			" AND NOT EXISTS (SELECT 1 FROM blocks n WHERE n.block_number = b.block_number + 1)"),
		"recorded history must have no gaps")

	assert.Equal(t, 6, countRows(t, s, "SELECT count(*) FROM swap_events WHERE status = 'canonical'"))
	assert.Equal(t, 2, countRows(t, s, "SELECT count(*) FROM swap_events WHERE status = 'orphaned'"))
	assert.Equal(t, wantRollbacks, countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'rollback'"),
		"every rollback that happened must have exactly one version row describing it")
}

// -----------------------------------------------------------------------
// A second reorg while the first one's heights are still being refilled
// -----------------------------------------------------------------------

// headFeed drives an Indexer with heads the way live Base delivers them, five a
// second, on a clock the test owns.
type headFeed struct {
	ix  *Indexer
	now time.Time
}

func newHeadFeed(t *testing.T, ix *Indexer) *headFeed {
	t.Helper()
	f := &headFeed{ix: ix, now: time.Unix(1800000000, 0)}
	old := nowFunc
	nowFunc = func() time.Time { return f.now }
	t.Cleanup(func() { nowFunc = old })
	return f
}

func (f *headFeed) send(b *Block) error {
	f.now = f.now.Add(200 * time.Millisecond)
	return f.ix.Ingestor.processBlock(context.Background(), b)
}

// chainOf builds the blocks from..to of one fork on top of parentHash.
func chainOf(build func(uint64, string) *Block, from, to uint64, parentHash string) []*Block {
	var out []*Block
	for n := from; n <= to; n++ {
		b := build(n, parentHash)
		out, parentHash = append(out, b), b.Hash
	}
	return out
}

// assertConvergedOn checks that the store holds exactly 1..tip, linked, ending
// in fork, with one canonical swap per height and a commit log that replays to
// that count.
func assertConvergedOn(t *testing.T, s *store.Store, fork []*Block) {
	t.Helper()
	tip := int(fork[len(fork)-1].Number)
	assert.Equal(t, tip, countRows(t, s, "SELECT count(*) FROM blocks WHERE block_number BETWEEN 1 AND $1", tip))
	assert.Equal(t, tip, countRows(t, s, "SELECT count(*) FROM blocks"))
	assert.Equal(t, 0, nonLinkingPairs(t, s))
	for _, b := range fork {
		assert.Equal(t, b.Hash, blockHashAt(t, s, b.Number), "height %d", b.Number)
		assert.Equal(t, "canonical", swapStatusFor(t, s, b.Hash), "height %d", b.Number)
	}
	assert.Equal(t, tip, countRows(t, s, "SELECT count(*) FROM swap_events WHERE status = 'canonical'"))
	_, replayed := replayCommitLog(t, s)
	assert.Equal(t, tip, replayed, "the commit log must replay to the canonical count")
}

// The first reorg leaves 1,2,3,_,5b. The chain then moves to a third fork before
// height 4 is refilled, so every honest answer for 4 contradicts 5b.
func TestIndexer_SecondReorgBeforeTheRefillConvergesWithoutARestart(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	client := newFakeRPCClient()
	ix := newIndexerOn(t, s, client, fetcher)
	ingestCanonical(t, ix, client, 5)
	feed := newHeadFeed(t, ix)

	forkB := chainOf(forkBlock, 4, 5, canonicalHash(3))
	serveFork(client, fetcher, forkB...)
	require.NoError(t, feed.send(forkB[1]))

	forkC := chainOf(altForkBlock, 4, 100, canonicalHash(3))
	serveFork(client, fetcher, forkC...)
	require.ErrorIs(t, feed.send(forkC[2]), ErrStaleBlock)
	for _, b := range forkC[3:] {
		_ = feed.send(b)
	}

	require.NoError(t, ix.Pipeline.Halted())
	assertConvergedOn(t, s, forkC)
}

// The second reorg replaces a height already refilled: 4c arrives while the store
// holds 1,2,3,4b,_,6b, and the walk down from 6b stops at the hole.
func TestIndexer_SecondReorgPartWayThroughTheRefillConvergesWithoutARestart(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	client := newFakeRPCClient()
	ix := newIndexerOn(t, s, client, fetcher)
	ingestCanonical(t, ix, client, 6)
	feed := newHeadFeed(t, ix)

	forkB := chainOf(forkBlock, 4, 6, canonicalHash(3))
	serveFork(client, fetcher, forkB...)
	require.NoError(t, feed.send(forkB[2]))

	forkC := chainOf(altForkBlock, 4, 100, canonicalHash(3))
	serveFork(client, fetcher, forkC...)
	client.addBlock(forkB[0])
	client.setLogs(4, swapLogFor(forkB[0], 0))
	require.Error(t, feed.send(forkC[3]))
	require.Equal(t, forkB[0].Hash, blockHashAt(t, s, 4), "the refill must have started on the old fork")
	client.addBlock(forkC[0])
	client.setLogs(4, swapLogFor(forkC[0], 0))
	for _, b := range forkC[4:] {
		_ = feed.send(b)
	}

	require.NoError(t, ix.Pipeline.Halted())
	assertConvergedOn(t, s, forkC)
}

// A node that is two seconds behind the reorg is only behind: nothing recorded is
// discarded, and the refill succeeds once it catches up.
func TestIndexer_NodeLaggingForSecondsIsNotTreatedAsASecondReorg(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	client := newFakeRPCClient()
	ix := newIndexerOn(t, s, client, fetcher)
	ingestCanonical(t, ix, client, 5)
	feed := newHeadFeed(t, ix)

	forkB := chainOf(forkBlock, 4, 20, canonicalHash(3))
	serveFork(client, fetcher, forkB...)
	require.NoError(t, feed.send(forkB[1]))

	client.addBlock(pipelineBlock(4))
	before := commitLogSnapshot(t, s)
	for _, b := range forkB[2:12] {
		require.ErrorIs(t, feed.send(b), ErrStaleBlock)
	}
	assert.Equal(t, before, commitLogSnapshot(t, s))
	assert.Equal(t, forkB[1].Hash, blockHashAt(t, s, 5), "the correct tip must not be discarded")

	client.addBlock(forkB[0])
	for _, b := range forkB[12:] {
		require.NoError(t, feed.send(b))
	}
	assertConvergedOn(t, s, forkB)
	assert.Equal(t, 1, countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'rollback'"))
}

// A node that lags for longer than recovery waits makes it discard a correct
// tip. That must cost a refetch and nothing else.
func TestIndexer_RecoveringBecauseOfALaggingNodeStillConverges(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	client := newFakeRPCClient()
	ix := newIndexerOn(t, s, client, fetcher)
	ingestCanonical(t, ix, client, 5)
	feed := newHeadFeed(t, ix)

	forkB := chainOf(forkBlock, 4, 200, canonicalHash(3))
	serveFork(client, fetcher, forkB...)
	require.NoError(t, feed.send(forkB[1]))

	// The abandoned blocks are what the node still serves by number.
	client.addBlock(pipelineBlock(4))
	client.addBlock(pipelineBlock(5))
	client.setLogs(4, swapLogFor(pipelineBlock(4), 0), swapLogFor(forkB[0], 0))
	client.setLogs(5, swapLogFor(pipelineBlock(5), 0), swapLogFor(forkB[1], 0))
	for _, b := range forkB[2:70] {
		_ = feed.send(b)
	}
	require.Greater(t, countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'rollback'"), 1,
		"recovery must have run, or this test shows nothing")

	client.addBlock(forkB[0])
	client.addBlock(forkB[1])
	for _, b := range forkB[70:] {
		_ = feed.send(b)
	}
	require.NoError(t, ix.Pipeline.Halted())
	assertConvergedOn(t, s, forkB)
	assert.Equal(t, "orphaned", swapStatusFor(t, s, canonicalHash(4)))
	assert.Equal(t, "orphaned", swapStatusFor(t, s, canonicalHash(5)))
}

// Recovery may not orphan a finalized row any more than a restart may.
func TestIndexer_RecoveryHaltsWhenTheRangeToClearIsFinalized(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	client := newFakeRPCClient()
	ix := newIndexerOn(t, s, client, fetcher)
	ingestCanonical(t, ix, client, 5)
	feed := newHeadFeed(t, ix)

	forkB := chainOf(forkBlock, 4, 5, canonicalHash(3))
	serveFork(client, fetcher, forkB...)
	require.NoError(t, feed.send(forkB[1]))
	_, err := s.DB.ExecContext(context.Background(), "UPDATE swap_events SET confidence = 'finalized' WHERE block_hash = $1", forkB[1].Hash)
	require.NoError(t, err)
	before := commitLogSnapshot(t, s)

	forkC := chainOf(altForkBlock, 4, 100, canonicalHash(3))
	serveFork(client, fetcher, forkC...)
	for _, b := range forkC[2:] {
		if err = feed.send(b); ix.Pipeline.Halted() != nil {
			break
		}
	}
	assert.ErrorIs(t, err, ErrPipelineHalted, "the ingestor only stops for a halt it is told about")
	assert.ErrorIs(t, err, store.ErrFinalizedInRange)
	assert.Equal(t, before, commitLogSnapshot(t, s))
	assert.Equal(t, "canonical", swapStatusFor(t, s, forkB[1].Hash))
}

// A hole delays the halt for a fork deeper than the lookback; it must not
// prevent it.
func TestIndexer_SecondReorgBeyondLookbackStillHalts(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	client := newFakeRPCClient()
	ix := NewIndexer(s, client, fetcher, testPoolAddr, 2, testLogger())
	ingestCanonical(t, ix, client, 8)
	feed := newHeadFeed(t, ix)

	forkB := chainOf(forkBlock, 7, 8, canonicalHash(6))
	serveFork(client, fetcher, forkB...)
	require.NoError(t, feed.send(forkB[1]))

	forkC := chainOf(altForkBlock, 2, 100, canonicalHash(1))
	serveFork(client, fetcher, forkC...)
	var err error
	for _, b := range forkC[7:] {
		if err = feed.send(b); ix.Pipeline.Halted() != nil {
			break
		}
	}
	assert.ErrorIs(t, err, ErrPipelineHalted)
	assert.ErrorIs(t, err, ErrNoCommonAncestor)
	assert.Equal(t, canonicalHash(6), blockHashAt(t, s, 6))
}

// The store can have a hole lower than the one the detector knows about. Recovery
// discards everything above it, so the ingestor has to go back that far too.
func TestIndexer_RecoveryRefillsFromItsOwnResumePoint(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	client := newFakeRPCClient()
	ix := newIndexerOn(t, s, client, fetcher)
	ingestCanonical(t, ix, client, 5)
	feed := newHeadFeed(t, ix)

	forkB := chainOf(forkBlock, 4, 5, canonicalHash(3))
	serveFork(client, fetcher, forkB...)
	require.NoError(t, feed.send(forkB[1]))
	_, err := s.DB.ExecContext(context.Background(), "DELETE FROM blocks WHERE block_number = 2")
	require.NoError(t, err)

	forkC := chainOf(altForkBlock, 4, 100, canonicalHash(3))
	serveFork(client, fetcher, forkC...)
	for _, b := range forkC[2:] {
		_ = feed.send(b)
	}
	require.NoError(t, ix.Pipeline.Halted())
	assertConvergedOn(t, s, forkC)
}

// Refusals count only while they are consecutive. The first lag here ends just
// short of recovery; a later one at the same height starts from zero.
func TestIndexer_ASuccessfulRefillForgetsEarlierRefusals(t *testing.T) {
	_, fetcher, s := newTestPipeline(t, 64)
	client := newFakeRPCClient()
	ix := newIndexerOn(t, s, client, fetcher)
	ingestCanonical(t, ix, client, 5)
	feed := newHeadFeed(t, ix)

	for _, fork := range [][]*Block{
		chainOf(forkBlock, 4, 5, canonicalHash(3)),
		chainOf(altForkBlock, 4, 5, canonicalHash(3)),
	} {
		serveFork(client, fetcher, fork...)
		require.NoError(t, feed.send(fork[1]))

		client.addBlock(pipelineBlock(4))
		for range 45 { // nine seconds
			require.ErrorIs(t, feed.send(fork[1]), ErrStaleBlock)
		}
		require.Equal(t, fork[1].Hash, blockHashAt(t, s, 5), "a lagging node must not cost the tip")
		client.addBlock(fork[0])
		require.NoError(t, feed.send(fork[1]))
		assertConvergedOn(t, s, fork)
	}
	assert.Equal(t, 2, countRows(t, s, "SELECT count(*) FROM commit_log WHERE operation = 'rollback'"),
		"the two reorgs, and no recovery")
}

// The promoter runs beside the ingestor, so its passes land in the middle of a
// recovery. Every recovery here waits for a pass to start before it opens its
// transaction, and the passes run back to back.
func TestIndexer_RecoveryAndPromotionRunConcurrently(t *testing.T) {
	const rounds = 20
	_, fetcher, s := newTestPipeline(t, 64)
	client := newFakeRPCClient()
	node := newFakeTagFetcher().set(SafeTag, 3).set(FinalizedTag, 2)

	recoveries := 0
	logger := slog.New(&onRecordHandler{
		msg: "recorded history keeps contradicting the node; recovering from the store",
		fn: func(slog.Record) {
			recoveries++
			seen := node.callCount(SafeTag)
			for deadline := time.Now().Add(5 * time.Second); node.callCount(SafeTag) == seen; time.Sleep(50 * time.Microsecond) {
				if time.Now().After(deadline) {
					t.Error("no promotion pass started")
					return
				}
			}
		},
	})
	ix := NewIndexer(s, client, fetcher, testPoolAddr, 64, logger)
	ingestCanonical(t, ix, client, 3)
	feed := newHeadFeed(t, ix)
	final := chainOf(func(n uint64, _ string) *Block { return pipelineBlock(n) }, 1, 3, "")
	node.serve(final...)

	promoter := NewConfidencePromoter(s, node, testLogger())
	ctx := context.Background()
	stop, done := make(chan struct{}), make(chan error, 1)
	go func() {
		for {
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
			if err := promoter.RunPromotion(ctx); err != nil {
				done <- err
				return
			}
		}
	}()

	for range rounds {
		base := final[len(final)-1]
		h := base.Number
		original := func(n uint64, parent string) *Block {
			b := pipelineBlock(n)
			b.ParentHash = parent
			return b
		}
		forkA := chainOf(original, h+1, h+2, base.Hash)
		forkB := chainOf(forkBlock, h+1, h+2, base.Hash)
		forkC := chainOf(altForkBlock, h+1, h+6, base.Hash)

		serveFork(client, fetcher, forkA...)
		for _, b := range forkA {
			require.NoError(t, feed.send(b))
		}
		serveFork(client, fetcher, forkB...)
		require.NoError(t, feed.send(forkB[1]))

		// From here the node's tags are on the winning fork, above the hole.
		serveFork(client, fetcher, forkC...)
		node.serve(forkC...).setBlock(SafeTag, forkC[5]).setBlock(FinalizedTag, forkC[4])
		require.ErrorIs(t, feed.send(forkC[2]), ErrStaleBlock)
		require.ErrorIs(t, feed.send(forkC[3]), ErrStaleBlock)
		feed.now = feed.now.Add(recoverAfter)
		require.ErrorIs(t, feed.send(forkC[4]), ErrStaleBlock)
		require.NoError(t, feed.send(forkC[5]), "the head after a recovery must refill everything")
		final = append(final, forkC...)
	}

	close(stop)
	require.NoError(t, <-done, "no promotion pass may fail")
	require.NoError(t, ix.Pipeline.Halted())
	require.Equal(t, rounds, recoveries)
	assertConvergedOn(t, s, final)
	assert.Equal(t, 0, countRows(t, s,
		"SELECT count(*) FROM swap_events WHERE status = 'orphaned' AND confidence <> 'unsafe'"),
		"no block that lost may ever have been promoted")

	require.NoError(t, promoter.RunPromotion(ctx))
	tip := final[len(final)-1].Number
	for _, table := range []string{"blocks", "swap_events"} {
		assert.Equal(t, int(tip-1), countRows(t, s, "SELECT count(*) FROM "+table+" WHERE confidence = 'finalized'"), table)
		assert.Equal(t, 1, countRows(t, s, "SELECT count(*) FROM "+table+" WHERE confidence = 'safe'"), table)
	}
}
