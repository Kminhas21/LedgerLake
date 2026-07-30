package views

import (
	"context"
	"testing"
	"time"
)

// Clean, hand-computable prices from sqrt_price_x96 = 2^n: the raw price
// is 2^(2n-192), and the human USDC-per-WETH price multiplies that by
// 10^12 (see price.go's priceScaleExponent derivation). Using powers of
// two keeps every expected value an exact terminating decimal, so tests
// can assert on it precisely instead of tolerating rounding.
const (
	sqrtAt96 = "79228162514264337593543950336" // n=96 -> price 1000000000000
	sqrtAt95 = "39614081257132168796771975168" // n=95 -> price 250000000000
	sqrtAt94 = "19807040628566084398385987584" // n=94 -> price 62500000000
	sqrtAt93 = "9903520314283042199192993792"  // n=93 -> price 15625000000

	priceAt96 = "1000000000000"
	priceAt95 = "250000000000"
	priceAt94 = "62500000000"
	priceAt93 = "15625000000"
)

// TestOHLC1m_OpenCloseDeterministicWithinSameBlock is the direct test for
// defect 10: two swaps sharing one block (and therefore one
// block_timestamp) must still have a deterministic open and close, decided
// by log_index -- not by block_timestamp, which cannot distinguish them,
// and not by insertion order, which the query never sees.
//
// The higher-log_index swap is inserted first specifically so a query that
// (bug-for-bug) relied on physical row order rather than an explicit
// ORDER BY would return the wrong open/close here.
func TestOHLC1m_OpenCloseDeterministicWithinSameBlock(t *testing.T) {
	db := openTestViews(t)
	bucket := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)

	insertSwap(t, db, swapRow{block: 100, logIndex: 5, sqrtPX96: sqrtAt94, ts: bucket}) // later within the block
	insertSwap(t, db, swapRow{block: 100, logIndex: 2, sqrtPX96: sqrtAt93, ts: bucket}) // earlier within the block

	got, err := OHLC1m(context.Background(), db, testPool)
	if err != nil {
		t.Fatalf("OHLC1m: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("expected exactly 1 candle, got %d", len(got))
	}
	c := got[0]
	assertNumericEqual(t, priceAt93, c.Open, "open must be log_index 2's price (the earlier swap)")
	assertNumericEqual(t, priceAt94, c.Close, "close must be log_index 5's price (the later swap)")
	assertNumericEqual(t, priceAt94, c.High)
	assertNumericEqual(t, priceAt93, c.Low)
}

// TestOHLC1m_OpenHighLowCloseAcrossFourDistinctSwaps seeds four swaps in
// one bucket with four distinct, independently-identifiable prices --
// lowest, highest, first-by-block and last-by-block are all different
// values -- so open/high/low/close cannot pass by two of them accidentally
// matching the same seeded value the way a three-value fixture might.
// Insertion order is shuffled to prove the result depends on
// (block_number, log_index), not row-insertion order.
func TestOHLC1m_OpenHighLowCloseAcrossFourDistinctSwaps(t *testing.T) {
	db := openTestViews(t)
	bucket := time.Date(2024, 6, 1, 9, 0, 0, 0, time.UTC)

	// block 101 (open):  price 250000000000
	// block 102 (low):   price 15625000000
	// block 103 (high):  price 1000000000000
	// block 104 (close): price 62500000000
	insertSwap(t, db, swapRow{block: 104, logIndex: 0, sqrtPX96: sqrtAt94, ts: bucket.Add(30 * time.Second)})
	insertSwap(t, db, swapRow{block: 101, logIndex: 0, sqrtPX96: sqrtAt95, ts: bucket})
	insertSwap(t, db, swapRow{block: 103, logIndex: 0, sqrtPX96: sqrtAt96, ts: bucket.Add(20 * time.Second)})
	insertSwap(t, db, swapRow{block: 102, logIndex: 0, sqrtPX96: sqrtAt93, ts: bucket.Add(10 * time.Second)})

	got, err := OHLC1m(context.Background(), db, testPool)
	if err != nil {
		t.Fatalf("OHLC1m: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("expected exactly 1 candle, got %d", len(got))
	}
	c := got[0]
	assertNumericEqual(t, priceAt95, c.Open, "block 101 is earliest")
	assertNumericEqual(t, priceAt94, c.Close, "block 104 is latest")
	assertNumericEqual(t, priceAt96, c.High, "block 103 has the highest price")
	assertNumericEqual(t, priceAt93, c.Low, "block 102 has the lowest price")
}

// TestOHLC1m_BucketsByMinuteOrderedNewestFirst proves swaps in different
// minutes land in different candles, and that candles come back newest
// bucket first.
func TestOHLC1m_BucketsByMinuteOrderedNewestFirst(t *testing.T) {
	db := openTestViews(t)
	minuteA := time.Date(2024, 6, 1, 9, 0, 0, 0, time.UTC)
	minuteB := minuteA.Add(time.Minute)

	insertSwap(t, db, swapRow{block: 1, logIndex: 0, sqrtPX96: sqrtAt95, ts: minuteA})
	insertSwap(t, db, swapRow{block: 2, logIndex: 0, sqrtPX96: sqrtAt96, ts: minuteB})

	got, err := OHLC1m(context.Background(), db, testPool)
	if err != nil {
		t.Fatalf("OHLC1m: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected exactly 2 candles, got %d", len(got))
	}
	if !got[0].Time.Equal(minuteB) || !got[1].Time.Equal(minuteA) {
		t.Fatalf("expected newest-bucket-first ordering [%s, %s], got [%s, %s]",
			minuteB, minuteA, got[0].Time, got[1].Time)
	}
	assertNumericEqual(t, priceAt96, got[0].Open)
	assertNumericEqual(t, priceAt95, got[1].Open)
}

// TestOHLC1m_ExcludesOrphanedRows seeds a canonical swap and an orphaned
// one with a distinctly different price in the same minute, and proves the
// candle reflects only the canonical swap.
func TestOHLC1m_ExcludesOrphanedRows(t *testing.T) {
	db := openTestViews(t)
	bucket := time.Date(2024, 6, 1, 9, 0, 0, 0, time.UTC)

	insertSwap(t, db, swapRow{block: 1, logIndex: 0, sqrtPX96: sqrtAt95, status: "canonical", ts: bucket})
	insertSwap(t, db, swapRow{block: 2, logIndex: 0, sqrtPX96: sqrtAt96, status: "orphaned", ts: bucket.Add(10 * time.Second)})

	got, err := OHLC1m(context.Background(), db, testPool)
	if err != nil {
		t.Fatalf("OHLC1m: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("expected exactly 1 candle, got %d", len(got))
	}
	c := got[0]
	assertNumericEqual(t, priceAt95, c.Open)
	assertNumericEqual(t, priceAt95, c.High, "the orphaned swap's higher price must not count")
	assertNumericEqual(t, priceAt95, c.Low)
	assertNumericEqual(t, priceAt95, c.Close)
}
