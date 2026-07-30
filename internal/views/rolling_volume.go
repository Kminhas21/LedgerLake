package views

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// RollingVolume computes trade volume for pool, bucketed into fixed windows
// of the given duration, and returns at most the 100 most recent buckets
// keyed by each bucket's start time.
//
// Volume is SUM(ABS(amount1)) per bucket. USDC is token1 on this project's
// WETH/USDC pool (see Price's doc comment for the token-ordering
// derivation), so amount1 is already denominated in USDC base units --
// unlike Price and OHLC1m, no decimal-scaling conversion is needed here,
// only the sign needs stripping (a swap's amount1 is negative when USDC
// leaves the pool).
//
// Values are returned as strings, not float64. amount1 is Postgres NUMERIC
// precisely so a raw on-chain value survives with every digit intact (see
// swap_events.go's SwapEvent doc comment: "NUMERIC as string to preserve
// precision -- never float"). A summed volume can exceed what a float64's
// ~16 significant digits represent exactly, so returning float64 here would
// reintroduce the exact failure mode that convention exists to prevent.
//
// window is honored, not decorative: it is bound as a Postgres interval and
// controls the bucket width via date_bin, so RollingVolume(..., 5*time.Minute)
// and RollingVolume(..., time.Hour) genuinely compute different bucketings
// rather than both falling back to a hardcoded width.
func RollingVolume(ctx context.Context, db *sql.DB, pool string, window time.Duration) (map[time.Time]string, error) {
	if window <= 0 {
		return nil, fmt.Errorf("views: rolling volume: window must be positive, got %s", window)
	}

	rows, err := db.QueryContext(ctx, `
		SELECT date_bin($2::interval, block_timestamp, TIMESTAMPTZ 'epoch') AS bucket,
		       SUM(ABS(amount1))::text AS volume
		FROM swap_events
		WHERE pool_address = $1 AND status = 'canonical'
		GROUP BY bucket
		ORDER BY bucket DESC
		LIMIT 100
	`, pool, intervalLiteral(window))
	if err != nil {
		return nil, fmt.Errorf("views: rolling volume: %w", err)
	}
	defer rows.Close()

	out := map[time.Time]string{}
	for rows.Next() {
		var bucket time.Time
		var volume string
		if err := rows.Scan(&bucket, &volume); err != nil {
			return nil, fmt.Errorf("views: rolling volume: scan: %w", err)
		}
		// pgx decodes TIMESTAMPTZ into time.Local, not time.UTC -- the
		// same instant, but a time.Time with a different Location value.
		// map[time.Time]... keys compare with ==, which time.Time's
		// Location is part of, so a caller building a lookup key with
		// time.UTC() (the ordinary thing to do) would silently miss every
		// entry despite it representing the identical bucket. Normalizing
		// to UTC here makes the map's keys match what any caller
		// constructs the obvious way.
		out[bucket.UTC()] = volume
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("views: rolling volume: %w", err)
	}
	return out, nil
}

// intervalLiteral renders window as a Postgres interval literal in whole
// milliseconds. Milliseconds (rather than fractional seconds) sidesteps any
// ambiguity in how a fractional-second literal like "1.5 seconds" gets
// parsed, at a granularity far finer than any bucket width this package's
// callers use.
func intervalLiteral(window time.Duration) string {
	return fmt.Sprintf("%d milliseconds", window.Milliseconds())
}
