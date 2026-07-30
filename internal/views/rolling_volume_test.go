package views

import (
	"context"
	"testing"
	"time"
)

// TestRollingVolume_SumsAbsAmount1PerBucket seeds three swaps in one
// 5-minute bucket and one in the next, with amount1 values whose absolute
// sum is computed by hand, and asserts the exact sum -- not merely "no
// error and a non-empty map".
//
// Bucket edges align to `date_bin`'s default origin (epoch, i.e. every
// wall-clock 5-minute mark), so timestamps are chosen at :00-:04 (bucket A)
// and :05 (bucket B) to land unambiguously on either side of the boundary
// without depending on RollingVolume's internals to know where it falls.
func TestRollingVolume_SumsAbsAmount1PerBucket(t *testing.T) {
	db := openTestViews(t)
	base := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)

	// Bucket A: [12:00, 12:05). amount1 = -300, 150, -50 -> |sum| = 500.
	insertSwap(t, db, swapRow{block: 1, logIndex: 0, amount1: "-300", ts: base})
	insertSwap(t, db, swapRow{block: 1, logIndex: 1, amount1: "150", ts: base.Add(2 * time.Minute)})
	insertSwap(t, db, swapRow{block: 1, logIndex: 2, amount1: "-50", ts: base.Add(4 * time.Minute)})
	// Bucket B: [12:05, 12:10). amount1 = -1000 -> |sum| = 1000.
	insertSwap(t, db, swapRow{block: 2, logIndex: 0, amount1: "-1000", ts: base.Add(5 * time.Minute)})

	got, err := RollingVolume(context.Background(), db, testPool, 5*time.Minute)
	if err != nil {
		t.Fatalf("RollingVolume: %v", err)
	}

	bucketA := base
	bucketB := base.Add(5 * time.Minute)
	if len(got) != 2 {
		t.Fatalf("expected exactly 2 buckets, got %d: %v", len(got), got)
	}
	assertNumericEqual(t, "500", got[bucketA], "bucket A: |-300| + |150| + |-50|")
	assertNumericEqual(t, "1000", got[bucketB], "bucket B: |-1000|")
}

// TestRollingVolume_WindowParameterIsHonored proves window actually
// controls bucket width rather than being a dead parameter hardcoded to 5
// minutes. Two swaps 6 minutes apart land in different 5-minute buckets
// but the same 10-minute bucket, so the returned bucket *count* differs
// between the two calls -- a hardcoded-5-minutes implementation would
// return the same 2-bucket answer for both calls and fail this test.
func TestRollingVolume_WindowParameterIsHonored(t *testing.T) {
	db := openTestViews(t)
	base := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)

	insertSwap(t, db, swapRow{block: 1, logIndex: 0, amount1: "-100", ts: base})
	insertSwap(t, db, swapRow{block: 2, logIndex: 0, amount1: "-200", ts: base.Add(6 * time.Minute)})

	got5, err := RollingVolume(context.Background(), db, testPool, 5*time.Minute)
	if err != nil {
		t.Fatalf("RollingVolume(5m): %v", err)
	}
	if len(got5) != 2 {
		t.Fatalf("with a 5-minute window the two swaps must land in different buckets, got %d buckets: %v", len(got5), got5)
	}

	got10, err := RollingVolume(context.Background(), db, testPool, 10*time.Minute)
	if err != nil {
		t.Fatalf("RollingVolume(10m): %v", err)
	}
	if len(got10) != 1 {
		t.Fatalf("with a 10-minute window both swaps must land in the same bucket, got %d buckets: %v", len(got10), got10)
	}
	bucket := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)
	assertNumericEqual(t, "300", got10[bucket], "|-100| + |-200| in the single 10-minute bucket")
}

// TestRollingVolume_RejectsNonPositiveWindow pins the guard against a
// caller passing a zero or negative duration, which date_bin would
// otherwise either reject with an opaque Postgres error or (for a negative
// interval) silently misbehave.
func TestRollingVolume_RejectsNonPositiveWindow(t *testing.T) {
	db := openTestViews(t)
	for _, w := range []time.Duration{0, -time.Minute} {
		_, err := RollingVolume(context.Background(), db, testPool, w)
		if err == nil {
			t.Fatalf("window=%s must be rejected", w)
		}
	}
}

// TestRollingVolume_ExcludesOrphanedRows seeds one canonical and one
// orphaned swap in the same bucket and proves only the canonical amount is
// counted -- not merely that the query runs without error.
func TestRollingVolume_ExcludesOrphanedRows(t *testing.T) {
	db := openTestViews(t)
	base := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)

	insertSwap(t, db, swapRow{block: 1, logIndex: 0, amount1: "-400", status: "canonical", ts: base})
	insertSwap(t, db, swapRow{block: 1, logIndex: 1, amount1: "-9999", status: "orphaned", ts: base.Add(time.Minute)})

	got, err := RollingVolume(context.Background(), db, testPool, 5*time.Minute)
	if err != nil {
		t.Fatalf("RollingVolume: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("expected exactly 1 bucket, got %d: %v", len(got), got)
	}
	assertNumericEqual(t, "400", got[base], "the orphaned row's 9999 must not be counted")
}
