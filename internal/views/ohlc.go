package views

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// OHLC is one 1-minute open/high/low/close candle for a pool. Prices are
// USDC per WETH (see Price's doc comment for the token-order and decimal-
// scaling derivation), returned as decimal strings for the same precision
// reason as Price: sqrt_price_x96 and its square are far outside what a
// float64 represents exactly.
type OHLC struct {
	Open, High, Low, Close string
	Time                   time.Time
}

// OHLC1m computes 1-minute OHLC candles for pool from swap_events,
// returning at most the 60 most recent minutes, newest first.
//
// # Why open/close are ordered by (block_number, log_index), not timestamp
//
// Every swap in the same block shares one block_timestamp -- block_timestamp
// has one value per block, not per log. A minute that contains more than
// one swap against this pool from the same block therefore has multiple
// rows tied on the only column `ORDER BY block_timestamp` can see, and
// Postgres makes no promise about which tied row array_agg would place
// first. Picking "the open" or "the close" that way is not merely
// unspecified in theory: it can differ between two runs of the identical
// query over the identical data. (block_number, log_index) is this
// project's canonical, gap-free event ordering everywhere a deterministic
// sequence of swaps matters -- see internal/store/time_travel.go's
// TableAsOfBlock and internal/query/executor.go's plan(), both of which
// order by exactly this pair -- so it is used here for the same reason:
// two swaps in the same block are still fully ordered by log_index, and
// that ordering does not depend on wall-clock or storage details that
// could vary run to run.
func OHLC1m(ctx context.Context, db *sql.DB, pool string) ([]OHLC, error) {
	priceExpr := rawToHumanPriceExpr("sqrt_price_x96")

	rows, err := db.QueryContext(ctx, `
		WITH priced AS (
		  SELECT block_timestamp, block_number, log_index,
		         `+priceExpr+` AS price
		  FROM swap_events
		  WHERE pool_address = $1 AND status = 'canonical'
		),
		bucketed AS (
		  SELECT date_trunc('minute', block_timestamp) AS bucket,
		         (array_agg(price ORDER BY block_number ASC, log_index ASC))[1]  AS open,
		         MAX(price) AS high,
		         MIN(price) AS low,
		         (array_agg(price ORDER BY block_number DESC, log_index DESC))[1] AS close
		  FROM priced
		  GROUP BY bucket
		)
		SELECT bucket, open::text, high::text, low::text, close::text
		FROM bucketed
		ORDER BY bucket DESC
		LIMIT 60
	`, pool)
	if err != nil {
		return nil, fmt.Errorf("views: ohlc: %w", err)
	}
	defer rows.Close()

	var out []OHLC
	for rows.Next() {
		var o OHLC
		if err := rows.Scan(&o.Time, &o.Open, &o.High, &o.Low, &o.Close); err != nil {
			return nil, fmt.Errorf("views: ohlc: scan: %w", err)
		}
		// See rolling_volume.go's identical comment: pgx decodes
		// TIMESTAMPTZ into time.Local, and normalizing to UTC keeps the
		// result portable and comparable with == rather than only with
		// .Equal().
		o.Time = o.Time.UTC()
		out = append(out, o)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("views: ohlc: %w", err)
	}
	return out, nil
}
