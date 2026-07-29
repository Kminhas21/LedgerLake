package query

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// MaxRows is the hard bound on how many rows one Execute call will return.
//
// swap_events grows continuously — the indexer is appending to it while
// queries run — and this layer is about to sit behind an HTTP endpoint, so
// `SELECT * FROM swap_events` with no filters is a way to pull the whole
// ledger into memory and hand it to a client. Something has to stop that.
//
// 10,000 is chosen as roughly "a large but sane answer": comfortably more
// rows than any interactive question about a pool or a block range produces,
// small enough that the result set and its map-per-row representation stay
// in the low tens of megabytes even at the widest SELECT *.
//
// Exceeding it is an error and never a truncation. A silently shortened
// result set is indistinguishable, to the caller, from a complete one — so
// truncating turns "too much data" into "a wrong answer", which is much
// worse. The caller is told to narrow the query instead.
const MaxRows = 10000

// ErrTooManyRows reports that a query matched more than MaxRows rows. It is
// a sentinel so an HTTP layer can map it to a 413/400 rather than a 500
// without matching on message text.
var ErrTooManyRows = errors.New("query: result set exceeds the row cap")

// columnType is how a swap_events column behaves in a comparison. It is
// coarser than the SQL type on purpose: what the executor needs to decide is
// which cast (if any) to put on the bound parameter and which literals are
// acceptable, and that is the same answer for every text column.
type columnType int

const (
	colBigint columnType = iota
	colInt
	colNumeric
	colText
	colTimestamp
)

// column is one swap_events column and its type.
type column struct {
	name string
	typ  columnType
}

// swapEventsSchema is swap_events as migrations/001_init.up.sql defines it,
// in table order.
//
// It is a hand-maintained copy of the migration rather than something read
// from information_schema, which is a real trade-off worth stating: a column
// added later by store.AddColumn (schema evolution, task 8) is not queryable
// through this package until it is added here too, and the failure mode is a
// clear "unknown column" error rather than anything silent. Keeping the list
// static keeps Execute free of a catalog round trip per call and makes the
// set of legal identifiers something you can read off the page.
var swapEventsSchema = []column{
	{"id", colBigint},
	{"block_number", colBigint},
	{"block_hash", colText},
	{"parent_hash", colText},
	{"log_index", colInt},
	{"tx_hash", colText},
	{"pool_address", colText},
	{"sender", colText},
	{"amount0", colNumeric},
	{"amount1", colNumeric},
	{"sqrt_price_x96", colNumeric},
	{"tick", colInt},
	{"liquidity", colNumeric},
	{"block_timestamp", colTimestamp},
	{"ingested_at", colTimestamp},
	{"confidence", colText},
	{"status", colText},
}

// swapEventsColumns indexes swapEventsSchema by name.
var swapEventsColumns = func() map[string]columnType {
	m := make(map[string]columnType, len(swapEventsSchema))
	for _, c := range swapEventsSchema {
		m[c.name] = c.typ
	}
	return m
}()

// columnList is the human-readable list of legal column names, for error
// messages: an error that says a name is wrong without saying what would be
// right sends the user to the source.
var columnList = func() string {
	names := make([]string, len(swapEventsSchema))
	for i, c := range swapEventsSchema {
		names[i] = c.name
	}
	return strings.Join(names, ", ")
}()

// Execute runs a parsed Query against db and returns the matching rows, one
// map per row keyed by column name.
//
// # What AS OF returns
//
// A query with `AS OF N` returns the canonical chain truncated at height N —
// what the chain says *now*, restricted to blocks at or below N. It does not
// reconstruct what the table looked like when N was the tip: a row that was
// canonical then and has since been orphaned by a reorg stays absent,
// because status is read as it stands today. See this package's doc comment
// and store.TableAsOfBlock, which document the same distinction at length.
// `AS OF 0` therefore returns no rows, and is not the same query as one with
// no AS OF clause at all.
//
// # Why this validates everything itself
//
// Execute takes a *Query, and *Query is an exported struct: any caller can
// build one by hand, so nothing here may assume Parse produced it. The
// tokenizer's character rules are not a security boundary — they are not
// even in the call path when the struct is built directly.
//
// That matters because column names cannot be bind parameters. Placeholders
// ($1, $2, ...) bind *values* into a prepared statement; Postgres cannot
// splice one into the statement's structure, and `SELECT $1 FROM t` selects
// a constant string rather than a column. So every identifier in the
// generated SQL has to be interpolated as text, and the only thing standing
// between a caller and arbitrary SQL is this function checking each name
// against swapEventsColumns and emitting the *table's* spelling rather than
// the caller's. (internal/store's AddColumn documents the same constraint
// for DDL.) Literal values, by contrast, are always bound — they never reach
// the statement text.
//
// The one thing Execute must never do is what the brief did: quietly
// substitute a default column for an unrecognised one. `WHERE
// nonexistent_column = 'x'` becoming `WHERE block_number = 'x'` is a wrong
// answer returned with total confidence, which is strictly worse than an
// error.
func Execute(ctx context.Context, db *sql.DB, q *Query) ([]map[string]interface{}, error) {
	if q == nil {
		return nil, fmt.Errorf("query: no query to execute")
	}
	if q.Table != "swap_events" {
		return nil, fmt.Errorf("query: unsupported table %q; this executor only reads swap_events", q.Table)
	}

	selectList, resultColumns, err := buildSelectList(q.Columns)
	if err != nil {
		return nil, err
	}

	// status = 'canonical' is pinned, not optional: everything this package
	// reads is the winning fork. Orphaned rows are retained by the store
	// (they are evidence of a reorg, and may be restored if the chain returns
	// to that fork), but they are not part of the ledger's answer to any
	// question asked here.
	where := []string{"status = 'canonical'"}
	var args []interface{}

	if q.HasAsOf {
		args = append(args, q.AsOfBlock)
		where = append(where, fmt.Sprintf("block_number <= $%d", len(args)))
	}

	for _, f := range q.Filters {
		clause, arg, err := buildFilter(f, len(args)+1)
		if err != nil {
			return nil, err
		}
		// Exactly one argument per filter, appended exactly once, and the
		// placeholder index is the position it lands in. The brief appended
		// each value twice and then indexed len(args)-1, so every filter left
		// a dangling argument and the counts drifted apart.
		args = append(args, arg)
		where = append(where, clause)
	}

	// LIMIT is MaxRows+1 so that "there were more" is observable: at exactly
	// MaxRows+1 rows we know the cap was exceeded without having to count the
	// whole table first. The limit is a compile-time constant, not caller
	// input, so interpolating it introduces nothing.
	stmt := fmt.Sprintf(
		"SELECT %s FROM swap_events WHERE %s ORDER BY block_number, log_index LIMIT %d",
		selectList, strings.Join(where, " AND "), MaxRows+1)

	rows, err := db.QueryContext(ctx, stmt, args...)
	if err != nil {
		return nil, fmt.Errorf("query: execute: %w", err)
	}
	defer rows.Close()

	// The driver's column names are used rather than resultColumns so the
	// keys always describe what actually came back. The error is checked
	// because a discarded one here (the brief's `rc, _ := rows.Columns()`)
	// leaves len(rc) == 0, and every row then scans into nothing and yields
	// an empty map — an empty answer that looks like "no data matched".
	names, err := rows.Columns()
	if err != nil {
		return nil, fmt.Errorf("query: reading result columns: %w", err)
	}
	if len(names) != len(resultColumns) {
		return nil, fmt.Errorf("query: expected %d result columns, got %d", len(resultColumns), len(names))
	}

	// Initialised, never nil: "nothing matched" and "the query failed" must
	// not look alike to a caller that only checks len().
	out := []map[string]interface{}{}
	for rows.Next() {
		vals := make([]interface{}, len(names))
		ptrs := make([]interface{}, len(names))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, fmt.Errorf("query: scan: %w", err)
		}
		row := make(map[string]interface{}, len(names))
		for i, name := range names {
			row[name] = vals[i]
		}
		out = append(out, row)

		if len(out) > MaxRows {
			return nil, fmt.Errorf(
				"%w: more than %d rows match; narrow the query with a WHERE clause or a lower AS OF height",
				ErrTooManyRows, MaxRows)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("query: reading rows: %w", err)
	}
	return out, nil
}

// buildSelectList validates the requested columns and returns the SQL select
// list plus the column names the result will carry, in order.
//
// NUMERIC columns are selected as ::text. amount0, amount1, sqrt_price_x96
// and liquidity hold raw on-chain integers — sqrt_price_x96 alone can reach
// 2^160 — which no float64 can represent, and scanning a NUMERIC into an
// interface{} invites exactly that. Rendering them as text keeps every digit
// and matches what store.TableAsOfBlock already does.
func buildSelectList(cols []string) (selectList string, resultColumns []string, err error) {
	if len(cols) == 0 {
		return "", nil, fmt.Errorf("query: no columns selected")
	}

	if len(cols) == 1 && cols[0] == "*" {
		exprs := make([]string, len(swapEventsSchema))
		names := make([]string, len(swapEventsSchema))
		for i, c := range swapEventsSchema {
			exprs[i] = selectExpr(c.name, c.typ)
			names[i] = c.name
		}
		// '*' is expanded here rather than passed through to Postgres so the
		// NUMERIC-to-text casts apply and the column order is fixed by this
		// file instead of by the physical table.
		return strings.Join(exprs, ", "), names, nil
	}

	exprs := make([]string, 0, len(cols))
	names := make([]string, 0, len(cols))
	for _, name := range cols {
		if name == "*" {
			return "", nil, fmt.Errorf("query: '*' cannot be combined with named columns")
		}
		typ, ok := swapEventsColumns[name]
		if !ok {
			return "", nil, fmt.Errorf("query: unknown column %q in the SELECT list; swap_events has: %s", name, columnList)
		}
		exprs = append(exprs, selectExpr(name, typ))
		names = append(names, name)
	}
	return strings.Join(exprs, ", "), names, nil
}

// selectExpr renders one validated column. The name written into the SQL is
// always the one from swapEventsSchema (see Execute's comment on why the
// caller's spelling never reaches the statement).
func selectExpr(name string, typ columnType) string {
	if typ == colNumeric {
		return fmt.Sprintf("%s::text AS %s", name, name)
	}
	return name
}

// buildFilter turns one Filter into a WHERE clause fragment and the single
// value to bind at placeholder index idx.
//
// The comparison is built from the column's declared type. The brief cast
// every ordering comparison to ::numeric, which is wrong for more than half
// the table: `tx_hash > '0xabc'` is a legitimate text comparison and any
// block_timestamp comparison is a timestamp one, and both fail outright once
// the bound value is forced to numeric.
func buildFilter(f Filter, idx int) (clause string, arg interface{}, err error) {
	typ, ok := swapEventsColumns[f.Column]
	if !ok {
		return "", nil, fmt.Errorf("query: unknown column %q in WHERE; swap_events has: %s", f.Column, columnList)
	}
	if f.Column == "status" {
		// status is the canonicity label, and this executor always pins it to
		// 'canonical'. A user filter on it could only contradict that pin or
		// be silently dropped, so it is refused with an explanation instead.
		// confidence is deliberately *not* restricted this way: filtering on
		// the confidence tier ("only finalized swaps") is one of the most
		// useful questions this layer answers.
		return "", nil, fmt.Errorf(
			"query: status cannot be filtered; this executor always reads the canonical set " +
				"(status = 'canonical'), so orphaned rows are never returned")
	}

	op, err := sqlOperator(f.Op)
	if err != nil {
		return "", nil, err
	}

	switch typ {
	case colBigint, colInt:
		// An integer column compared against a fractional or non-numeric
		// literal is a mistake worth naming here: left to Postgres it becomes
		// "invalid input syntax for type bigint", which does not say which
		// column or which value.
		if err := requireIntegerLiteral(f); err != nil {
			return "", nil, err
		}
		cast := "bigint"
		if typ == colInt {
			cast = "int"
		}
		return fmt.Sprintf("%s %s $%d::%s", f.Column, op, idx, cast), f.Value, nil

	case colNumeric:
		if err := requireNumericLiteral(f); err != nil {
			return "", nil, err
		}
		// The value is bound as text and cast: NUMERIC values here are far too
		// large for any Go numeric type to carry safely, so they stay strings
		// end to end.
		return fmt.Sprintf("%s %s $%d::numeric", f.Column, op, idx), f.Value, nil

	case colText:
		if f.Literal != LiteralString {
			return "", nil, fmt.Errorf(
				"query: %s is a text column; compare it with a quoted string literal, as in %s %s '%s'",
				f.Column, f.Column, op, f.Value)
		}
		// No cast: the parameter is text and so is the column, which is what
		// makes ordering comparisons on text work.
		return fmt.Sprintf("%s %s $%d", f.Column, op, idx), f.Value, nil

	case colTimestamp:
		if f.Literal != LiteralString {
			return "", nil, fmt.Errorf(
				"query: %s is a timestamp column; compare it with a quoted timestamp literal, as in %s %s '2024-01-01T00:00:00Z'",
				f.Column, f.Column, op)
		}
		// $n::text::timestamptz, not $n::timestamptz: the inner cast pins the
		// parameter's own type to text so the driver encodes a Go string as a
		// string, and Postgres does the timestamp parsing itself. Casting
		// straight to timestamptz would have the driver try to encode a Go
		// string as a timestamp value instead.
		return fmt.Sprintf("%s %s $%d::text::timestamptz", f.Column, op, idx), f.Value, nil
	}

	return "", nil, fmt.Errorf("query: column %q has an unhandled type", f.Column)
}

// sqlOperator maps an Op onto its SQL text. It rejects anything outside the
// defined set rather than defaulting, because a hand-built Query can carry
// any int at all and a default would turn Op(99) into a silent equality
// test.
func sqlOperator(op Op) (string, error) {
	switch op {
	case OpEq, OpNeq, OpLt, OpLte, OpGt, OpGte:
		return op.String(), nil
	}
	return "", fmt.Errorf("query: unknown comparison operator %s", op)
}

// requireNumericLiteral rejects values a numeric column cannot be compared
// against. A quoted literal is fine — '102' against block_number is exactly
// what the cast exists for — but its contents still have to be a number.
func requireNumericLiteral(f Filter) error {
	if !isNumericLiteral(f.Value) {
		return fmt.Errorf("query: %s is a numeric column and %q is not a number", f.Column, f.Value)
	}
	return nil
}

// requireIntegerLiteral is the same check for the integer columns, which
// additionally cannot take a fractional value.
func requireIntegerLiteral(f Filter) error {
	if err := requireNumericLiteral(f); err != nil {
		return err
	}
	if strings.Contains(f.Value, ".") {
		return fmt.Errorf("query: %s is an integer column and needs a whole number, got %q", f.Column, f.Value)
	}
	return nil
}

// isNumericLiteral reports whether s is an optional '-' followed by digits,
// optionally followed by '.' and more digits.
//
// This deliberately re-checks what the tokenizer already guarantees for
// parsed queries, because a hand-built Filter has never been near the
// tokenizer. It is also stricter than strconv.ParseFloat on purpose:
// ParseFloat accepts "1e400", "Inf" and "NaN", none of which mean anything
// as a swap amount.
func isNumericLiteral(s string) bool {
	if s == "" {
		return false
	}
	i := 0
	if s[i] == '-' {
		i++
	}
	digits := 0
	for i < len(s) && isDigit(s[i]) {
		i++
		digits++
	}
	if digits == 0 {
		return false
	}
	if i < len(s) && s[i] == '.' {
		i++
		frac := 0
		for i < len(s) && isDigit(s[i]) {
			i++
			frac++
		}
		if frac == 0 {
			return false
		}
	}
	return i == len(s)
}
