package views

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// Token decimal places for the two sides of the WETH/USDC 0.05% Base pool
// this project indexes (0xd0b53d9277642d899df5c87a3966a349a798f224).
//
// # Which token is token0 -- derivation, not assumption
//
// Uniswap V3 orders a pool's two tokens by ascending address and always
// treats the smaller address as "token0". On Base:
//
//	WETH: 0x4200000000000000000000000000000000000006
//	USDC: 0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913
//
// Comparing the two as numbers, 0x42... < 0x83..., so WETH is token0 and
// USDC is token1 for this pool. That ordering is what everything below
// depends on: sqrtPriceX96 is defined as sqrt(token1/token0) in *raw base
// units*, so (sqrtPriceX96/2^96)^2 here specifically equals
// (USDC base units)/(WETH base units) -- not the other way around. Getting
// the token order backwards would silently compute WETH-per-USDC instead
// of USDC-per-WETH, and both are small positive numbers that look
// plausible on their own; the mistake is only visible by checking which
// token the addresses say is which.
const (
	weth18Decimals = 18 // token0
	usdc6Decimals  = 6  // token1
)

// priceScaleExponent is token0Decimals - token1Decimals: the power of ten
// that converts the raw, base-unit price (USDC base units per WETH base
// unit) into a human USDC-per-WETH price.
//
// A pool's raw price already equals (token1 human units * 10^decimals1) /
// (token0 human units * 10^decimals0). Solving for the human ratio
// (token1 human / token0 human) means multiplying the raw price by
// 10^(decimals0 - decimals1) -- here 10^(18-6) = 10^12, a multiplication
// because token0 (WETH) has *more* decimals than token1 (USDC). Dividing
// instead of multiplying, or swapping which decimals value is which, is
// exactly the class of bug this constant's name and derivation are meant
// to make hard to get wrong silently.
const priceScaleExponent = weth18Decimals - usdc6Decimals // 12

// twoTo192 is 2^192 (2^96 squared) -- the fixed denominator of Uniswap
// V3's raw price formula, (sqrtPriceX96^2) / 2^192. It is written as a
// literal and computed once here rather than with POWER(2, 192) inside
// every query that needs it (Price below, and OHLC1m's `priced` CTE),
// which would otherwise recompute the same fixed value for every row.
const twoTo192 = "6277101735386680763835789423207666416102355444464034512896"

// rawToHumanPriceExpr is the SQL expression that turns a sqrt_price_x96
// column reference into a human USDC-per-WETH price, still as NUMERIC (no
// ::text cast -- callers append their own, since OHLC1m needs the numeric
// value for MIN/MAX/array_agg before casting the aggregated result).
func rawToHumanPriceExpr(sqrtPriceX96Column string) string {
	return fmt.Sprintf("((%s ^ 2) / %s::numeric) * (10::numeric ^ %d)",
		sqrtPriceX96Column, twoTo192, priceScaleExponent)
}

// Price returns the most recent trade price for pool, as USDC per WETH,
// and the block timestamp it was observed at. "Most recent" means highest
// (block_number, log_index) -- this project's canonical event order (see
// OHLC1m's doc comment) -- not highest block_timestamp, which ties within
// a block.
//
// The price is returned as a string, not a float64. sqrt_price_x96 runs to
// roughly 10^24-10^29 for realistic pool states, and float64 carries only
// about 16 significant decimal digits -- nowhere near enough to represent
// this value or its square without silently discarding precision. Postgres
// NUMERIC carries the whole computation exactly, so the value is cast to
// text only at the very end, matching swap_events.go's stated convention
// ("NUMERIC as string to preserve precision -- never float").
func Price(ctx context.Context, db *sql.DB, pool string) (string, time.Time, error) {
	var price string
	var ts time.Time
	err := db.QueryRowContext(ctx, `
		SELECT (`+rawToHumanPriceExpr("sqrt_price_x96")+`)::text, block_timestamp
		FROM swap_events
		WHERE pool_address = $1 AND status = 'canonical'
		ORDER BY block_number DESC, log_index DESC
		LIMIT 1
	`, pool).Scan(&price, &ts)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("views: price: %w", err)
	}
	// pgx decodes TIMESTAMPTZ into time.Local rather than time.UTC -- the
	// same instant, but with the host process's local zone attached, which
	// makes the value's *presentation* (and any caller comparing it with
	// == rather than .Equal()) depend on where this process happens to be
	// running. Normalizing to UTC here keeps the result portable.
	return price, ts.UTC(), nil
}
