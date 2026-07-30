package views

import (
	"context"
	"testing"
	"time"
)

// TestPrice_ScalesForTokenDecimals is the direct test for defect 9: the
// brief computed (sqrtPriceX96/2^96)^2 and returned it unscaled, which is
// the *raw* price (USDC base units per WETH base unit), off from the human
// USDC-per-WETH price by exactly 10^12.
//
// sqrt_price_x96 = 2^95 is chosen because it makes the raw price an exact
// power of two (2^190 / 2^192 = 1/4) with no repeating decimal, so the
// expected result is hand-computable exactly: 1/4 * 10^12 = 250000000000.
// An implementation that forgot the *10^12 scaling entirely would return
// "0.25" here, not "250000000000" -- a difference this test cannot miss.
func TestPrice_ScalesForTokenDecimals(t *testing.T) {
	db := openTestViews(t)
	insertSwap(t, db, swapRow{
		block: 1, logIndex: 0,
		sqrtPX96: "39614081257132168796771975168", // 2^95
	})

	price, _, err := Price(context.Background(), db, testPool)
	if err != nil {
		t.Fatalf("Price: %v", err)
	}
	assertNumericEqual(t, "250000000000", price)
}

// TestPrice_OrdersByBlockThenLogIndexNotTimestamp proves "most recent"
// means highest (block_number, log_index), not highest block_timestamp.
// Swap B is seeded with a *later* wall-clock timestamp but a *lower* block
// number than swap A; the canonical event order (used everywhere else in
// this project -- see OHLC1m's doc comment) says A is later, so Price must
// return A's price even though B's timestamp is greater.
func TestPrice_OrdersByBlockThenLogIndexNotTimestamp(t *testing.T) {
	db := openTestViews(t)
	early := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	late := early.Add(time.Hour)

	// Swap B: earlier block, but a later timestamp and a "louder" price, so
	// a timestamp-ordered or careless implementation would wrongly return it.
	insertSwap(t, db, swapRow{
		block: 3, logIndex: 5, ts: late,
		sqrtPX96: "79228162514264337593543950336", // 2^96 -> price 1000000000000
	})
	// Swap A: higher block number, earlier timestamp -- this is the
	// canonically "later" swap and must be what Price returns.
	insertSwap(t, db, swapRow{
		block: 5, logIndex: 0, ts: early,
		sqrtPX96: "39614081257132168796771975168", // 2^95 -> price 250000000000
	})

	price, ts, err := Price(context.Background(), db, testPool)
	if err != nil {
		t.Fatalf("Price: %v", err)
	}
	assertNumericEqual(t, "250000000000", price, "must return the higher-block swap, not the later-timestamp one")
	if !ts.Equal(early) {
		t.Fatalf("expected the returned timestamp to belong to the higher-block swap (%s), got %s", early, ts)
	}
}

// TestPrice_OrdersByLogIndexWithinTheSameBlock is the same ordering
// guarantee for two swaps that share a block (and therefore a
// block_timestamp) -- the case where only log_index can break the tie.
func TestPrice_OrdersByLogIndexWithinTheSameBlock(t *testing.T) {
	db := openTestViews(t)
	insertSwap(t, db, swapRow{
		block: 10, logIndex: 1,
		sqrtPX96: "79228162514264337593543950336", // 2^96 -> price 1000000000000
	})
	insertSwap(t, db, swapRow{
		block: 10, logIndex: 7,
		sqrtPX96: "39614081257132168796771975168", // 2^95 -> price 250000000000
	})

	price, _, err := Price(context.Background(), db, testPool)
	if err != nil {
		t.Fatalf("Price: %v", err)
	}
	assertNumericEqual(t, "250000000000", price, "log_index 7 is later than log_index 1 within the same block")
}

// TestPrice_ExcludesOrphanedRows seeds a canonical swap and a later,
// orphaned one, and proves the orphaned row is never returned even though
// it has a higher (block_number, log_index).
func TestPrice_ExcludesOrphanedRows(t *testing.T) {
	db := openTestViews(t)
	insertSwap(t, db, swapRow{
		block: 1, logIndex: 0, status: "canonical",
		sqrtPX96: "39614081257132168796771975168", // 2^95 -> price 250000000000
	})
	insertSwap(t, db, swapRow{
		block: 2, logIndex: 0, status: "orphaned",
		sqrtPX96: "79228162514264337593543950336", // 2^96 -> price 1000000000000
	})

	price, _, err := Price(context.Background(), db, testPool)
	if err != nil {
		t.Fatalf("Price: %v", err)
	}
	assertNumericEqual(t, "250000000000", price, "the orphaned row's price must never be returned")
}
