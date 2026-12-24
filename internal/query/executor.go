package query

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/jackc/pgx/v5/pgconn"
)

// MaxRows is the hard bound on how many rows one Execute call, or one
// store.TableAsOfBlock call, will return.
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

// errUnknownColumn marks "this name is not a column of the table". Execute
// matches on it to decide that its cached picture of the schema might be out
// of date and worth re-reading before it refuses the query. Callers see the
// wrapped message, which names the column and lists the real ones.
var errUnknownColumn = errors.New("unknown column")

// ErrInvalidQuery marks a failure caused by the *Query* itself — an
// unsupported table, a column swap_events does not have, a WHERE clause
// comparing the wrong kind of literal against a column's type, and so on —
// as distinct from a failure talking to the database (a dropped connection,
// swap_events itself missing, a scan error). Every such validation error
// plan() produces is wrapped in this sentinel, as is a value only Postgres
// could judge and refused (see executionError); that error carries Postgres's
// own message, which reaches the caller.
//
// It exists for the HTTP layer built on top of this package
// (internal/api/query_handler.go): that layer has to answer "is this a 400
// whose message is safe to show the caller, or a 500 whose real cause must
// stay server-side" for whatever Execute hands back, and internal/query's
// own error messages are deliberately good enough to show ("unknown column
// X", "status cannot be filtered") — see this package's doc comment on why
// the messages are written the way they are. Without a sentinel the only
// way to tell the two apart from outside this package would be matching on
// message text, which silently breaks the moment a message here is
// reworded. ErrTooManyRows is already this package's other sentinel in the
// same spirit; this one covers every refusal of the query itself.
var ErrInvalidQuery = errors.New("query: invalid query")

// columnType is how a column behaves in a comparison. It is coarser than the
// SQL type on purpose: what the executor needs to decide is which cast (if
// any) to put on the bound parameter and which literals are acceptable, and
// that is the same answer for every text column.
type columnType int

const (
	// colUnsupported is the zero value on purpose, so a Postgres type with no
	// entry in postgresTypes lands here rather than being mistaken for a real
	// type. Such a column can still be selected — reading a value needs no
	// type knowledge — but cannot be compared against a literal.
	colUnsupported columnType = iota
	colBigint
	colInt
	colNumeric
	colText
	colTimestamp
	colBool
)

// postgresTypes maps information_schema.columns.data_type onto the coarse
// kinds above. This mapping genuinely is fixed — it describes Postgres, not
// this project's schema — which is why it is the one part of the column
// picture that stays hardcoded.
//
// The six types store.AddColumn can create (NUMERIC, TEXT, BIGINT, INT,
// BOOLEAN, TIMESTAMPTZ) are all here, so any column schema evolution adds is
// both selectable and filterable. Anything else — a column added by a future
// hand-written migration with a type this table has never held — is
// selectable but not filterable, with an error that says so.
var postgresTypes = map[string]columnType{
	"bigint":                      colBigint,
	"integer":                     colInt,
	"smallint":                    colInt,
	"numeric":                     colNumeric,
	"text":                        colText,
	"character varying":           colText,
	"character":                   colText,
	"boolean":                     colBool,
	"timestamp with time zone":    colTimestamp,
	"timestamp without time zone": colTimestamp,
}

// column is one column of the table being queried.
type column struct {
	name     string
	typ      columnType
	pgType   string // the raw information_schema data_type, for error messages
	position int
}

// tableSchema is the set of columns a table has, in table order.
type tableSchema struct {
	columns []column
	byName  map[string]column
}

// names lists the column names for error messages: an error that says a name
// is wrong without saying what would be right sends the reader to the source.
func (s *tableSchema) names() string {
	out := make([]string, len(s.columns))
	for i, c := range s.columns {
		out[i] = c.name
	}
	return strings.Join(out, ", ")
}

// The schema cache. Reading information_schema on every query would be a
// round trip per call for an answer that changes perhaps twice a year, so the
// answer is cached per *sql.DB for the life of the process.
//
// Keying on the *sql.DB is what makes the cache safe when a process holds
// pools against more than one database (the test suite does): two pools never
// share an entry. The entries are never evicted, which is fine for a program
// that opens a handful of pools and would be a leak for one that opens pools
// per request — that is not a shape anything here uses.
//
// Staleness can only ever run in one direction that matters. A column added
// after the cache was filled is missing from it, and both paths that could
// hide that are closed: a *named* column that misses triggers a re-read
// before the query is refused (see Execute), and `SELECT *`, which has no
// name to miss on, re-reads unconditionally. A column *dropped* after the
// cache was filled is the opposite case — the stale entry names a column that
// no longer exists, and Postgres rejects the statement loudly rather than
// answering it wrongly. Neither direction can produce a quietly incomplete
// answer, which is the property that matters.
var (
	schemaCacheMu sync.RWMutex
	schemaCache   = map[*sql.DB]*tableSchema{}
)

// cachedSchema returns the cached schema for db, loading it on first use.
func cachedSchema(ctx context.Context, db *sql.DB, table string) (*tableSchema, error) {
	schemaCacheMu.RLock()
	s, ok := schemaCache[db]
	schemaCacheMu.RUnlock()
	if ok {
		return s, nil
	}
	return refreshSchema(ctx, db, table)
}

// refreshSchema re-reads the table's columns and replaces the cache entry.
func refreshSchema(ctx context.Context, db *sql.DB, table string) (*tableSchema, error) {
	s, err := loadSchema(ctx, db, table)
	if err != nil {
		return nil, err
	}
	schemaCacheMu.Lock()
	schemaCache[db] = s
	schemaCacheMu.Unlock()
	return s, nil
}

// loadSchema reads a table's columns from the catalog.
//
// This is what makes schema evolution (store.AddColumn) and this query layer
// agree with each other. With a hardcoded column list, a column added at
// runtime is simply absent from `SELECT *` — no error, no warning, a result
// set that looks complete and is not. That is the same defect as silently
// truncating a result set, one axis over, and this package refuses that for
// the same reason: a caller cannot tell an incomplete answer from a complete
// one, so quietly dropping data turns "the schema changed" into "the wrong
// answer".
func loadSchema(ctx context.Context, db *sql.DB, table string) (*tableSchema, error) {
	// table is not caller input — Execute has already required it to be
	// "swap_events" — and it is bound as a parameter here regardless, because
	// this is an ordinary value comparison rather than an identifier being
	// spliced into the statement's structure.
	rows, err := db.QueryContext(ctx, `
		SELECT column_name, data_type, ordinal_position
		FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = $1
		ORDER BY ordinal_position
	`, table)
	if err != nil {
		return nil, fmt.Errorf("query: reading the schema of %s: %w", table, err)
	}
	defer rows.Close()

	s := &tableSchema{byName: map[string]column{}}
	for rows.Next() {
		var c column
		if err := rows.Scan(&c.name, &c.pgType, &c.position); err != nil {
			return nil, fmt.Errorf("query: reading the schema of %s: %w", table, err)
		}
		// A data_type with no entry in postgresTypes yields colUnsupported,
		// which is selectable but not comparable.
		c.typ = postgresTypes[c.pgType]
		s.columns = append(s.columns, c)
		s.byName[c.name] = c
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("query: reading the schema of %s: %w", table, err)
	}
	if len(s.columns) == 0 {
		return nil, fmt.Errorf("query: table %s does not exist in the current schema; "+
			"has the database been migrated? (see migrations/)", table)
	}
	return s, nil
}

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
// against the table's real columns and emitting the *catalog's* spelling
// rather than the caller's. (internal/store's AddColumn documents the same
// constraint for DDL.) Literal values, by contrast, are always bound — they
// never reach the statement text.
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
	if db == nil {
		return nil, fmt.Errorf("query: no database to execute against")
	}
	if q.Table != "swap_events" {
		return nil, fmt.Errorf("%w: unsupported table %q; this executor only reads swap_events", ErrInvalidQuery, q.Table)
	}

	// `SELECT *` re-reads the catalog rather than trusting the cache. Every
	// other query names its columns, so a column the cache has not heard of
	// announces itself as a miss and is re-checked below; `*` names nothing,
	// so a stale cache there would silently return 17 of 18 columns.
	schema, err := loadSchemaFor(ctx, db, q)
	if err != nil {
		return nil, err
	}

	stmt, args, resultColumns, err := plan(q, schema)
	if errors.Is(err, errUnknownColumn) && !selectsEverything(q.Columns) {
		// The column may have been added since this process last looked. Read
		// the catalog again before refusing, so store.AddColumn's work becomes
		// queryable without a restart.
		fresh, refreshErr := refreshSchema(ctx, db, q.Table)
		if refreshErr != nil {
			return nil, refreshErr
		}
		stmt, args, resultColumns, err = plan(q, fresh)
	}
	if err != nil {
		return nil, err
	}

	rows, err := db.QueryContext(ctx, stmt, args...)
	if err != nil {
		return nil, executionError("execute", err)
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
		return nil, executionError("reading rows", err)
	}
	return out, nil
}

// IsDataException reports whether Postgres refused a value (SQLSTATE class 22:
// bad timestamp, unknown time zone, overflow), which is the caller's mistake.
// A refusal while connecting is ours whatever its code, so it never counts.
func IsDataException(err error) bool {
	return dataException(err) != nil
}

func dataException(err error) *pgconn.PgError {
	var connErr *pgconn.ConnectError
	var pgErr *pgconn.PgError
	if errors.As(err, &connErr) || !errors.As(err, &pgErr) || !strings.HasPrefix(pgErr.Code, "22") {
		return nil
	}
	return pgErr
}

// executionError is the backstop behind plan(): a value only Postgres can judge
// (timestamps have too many spellings to check here) is still an invalid query.
func executionError(step string, err error) error {
	if pgErr := dataException(err); pgErr != nil {
		// Message only: the wrapped driver error is not written for a caller.
		return fmt.Errorf("%w: %s", ErrInvalidQuery, pgErr.Message)
	}
	return fmt.Errorf("query: %s: %w", step, err)
}

// loadSchemaFor picks between the cached schema and a fresh read; see the
// comment at the call site for why `*` always re-reads.
func loadSchemaFor(ctx context.Context, db *sql.DB, q *Query) (*tableSchema, error) {
	if selectsEverything(q.Columns) {
		return refreshSchema(ctx, db, q.Table)
	}
	return cachedSchema(ctx, db, q.Table)
}

// selectsEverything reports whether the column list is the lone "*".
func selectsEverything(cols []string) bool {
	return len(cols) == 1 && cols[0] == "*"
}

// plan turns a validated Query into the statement text, its bind arguments,
// and the column names the result will carry. It is separate from Execute so
// that a stale-schema retry can simply run it again.
func plan(q *Query, schema *tableSchema) (stmt string, args []interface{}, resultColumns []string, err error) {
	selectList, resultColumns, err := buildSelectList(q.Columns, schema)
	if err != nil {
		// Wrapped here, in the one place both buildSelectList's error paths
		// funnel through, rather than at each of its return statements — see
		// ErrInvalidQuery's doc comment. errors.Is(err, errUnknownColumn)
		// still finds errUnknownColumn through this extra layer: multiple
		// %w verbs in one fmt.Errorf chain into a tree Is walks completely.
		return "", nil, nil, fmt.Errorf("%w: %w", ErrInvalidQuery, err)
	}

	// status = 'canonical' is pinned, not optional: everything this package
	// reads is the winning fork. Orphaned rows are retained by the store
	// (they are evidence of a reorg, and may be restored if the chain returns
	// to that fork), but they are not part of the ledger's answer to any
	// question asked here.
	where := []string{"status = 'canonical'"}

	if q.HasAsOf {
		// block_number is a BIGINT; the driver cannot encode a larger uint64.
		if q.AsOfBlock > math.MaxInt64 {
			return "", nil, nil, fmt.Errorf("%w: AS OF %d is above the largest block number, %d",
				ErrInvalidQuery, q.AsOfBlock, int64(math.MaxInt64))
		}
		args = append(args, q.AsOfBlock)
		where = append(where, fmt.Sprintf("block_number <= $%d", len(args)))
	}

	for _, f := range q.Filters {
		clause, arg, err := buildFilter(f, len(args)+1, schema)
		if err != nil {
			return "", nil, nil, fmt.Errorf("%w: %w", ErrInvalidQuery, err)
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
	stmt = fmt.Sprintf(
		"SELECT %s FROM swap_events WHERE %s ORDER BY block_number, log_index LIMIT %d",
		selectList, strings.Join(where, " AND "), MaxRows+1)
	return stmt, args, resultColumns, nil
}

// buildSelectList validates the requested columns against the table's real
// schema and returns the SQL select list plus the column names the result
// will carry, in order.
//
// NUMERIC columns are selected as ::text. amount0, amount1, sqrt_price_x96
// and liquidity hold raw on-chain integers — sqrt_price_x96 alone can reach
// 2^160 — which no float64 can represent, and scanning a NUMERIC into an
// interface{} invites exactly that. Rendering them as text keeps every digit
// and matches what store.TableAsOfBlock already does.
func buildSelectList(cols []string, schema *tableSchema) (selectList string, resultColumns []string, err error) {
	if len(cols) == 0 {
		return "", nil, fmt.Errorf("query: no columns selected")
	}

	if selectsEverything(cols) {
		exprs := make([]string, len(schema.columns))
		names := make([]string, len(schema.columns))
		for i, c := range schema.columns {
			exprs[i] = selectExpr(c)
			names[i] = c.name
		}
		// '*' is expanded here rather than passed through to Postgres so the
		// NUMERIC-to-text casts apply and the result-map keys are known before
		// the query runs. The column list comes from the catalog, so a column
		// added by store.AddColumn appears here without any change to this
		// file.
		return strings.Join(exprs, ", "), names, nil
	}

	exprs := make([]string, 0, len(cols))
	names := make([]string, 0, len(cols))
	for _, name := range cols {
		if name == "*" {
			return "", nil, fmt.Errorf("query: '*' cannot be combined with named columns")
		}
		c, ok := schema.byName[name]
		if !ok {
			return "", nil, fmt.Errorf("query: %w %q in the SELECT list; swap_events has: %s",
				errUnknownColumn, name, schema.names())
		}
		exprs = append(exprs, selectExpr(c))
		names = append(names, c.name)
	}
	return strings.Join(exprs, ", "), names, nil
}

// selectExpr renders one validated column. The name written into the SQL is
// always the catalog's (see Execute's comment on why the caller's spelling
// never reaches the statement).
func selectExpr(c column) string {
	if c.typ == colNumeric {
		return fmt.Sprintf("%s::text AS %s", c.name, c.name)
	}
	return c.name
}

// buildFilter turns one Filter into a WHERE clause fragment and the single
// value to bind at placeholder index idx.
//
// The comparison is built from the column's declared type. The brief cast
// every ordering comparison to ::numeric, which is wrong for more than half
// the table: `tx_hash > '0xabc'` is a legitimate text comparison and any
// block_timestamp comparison is a timestamp one, and both fail outright once
// the bound value is forced to numeric.
func buildFilter(f Filter, idx int, schema *tableSchema) (clause string, arg interface{}, err error) {
	c, ok := schema.byName[f.Column]
	if !ok {
		return "", nil, fmt.Errorf("query: %w %q in WHERE; swap_events has: %s",
			errUnknownColumn, f.Column, schema.names())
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

	// Postgres text cannot hold NUL, and no other type accepts it either.
	if strings.IndexByte(f.Value, 0) >= 0 {
		return "", nil, fmt.Errorf("query: the value compared with %s contains a NUL byte", c.name)
	}

	op, err := sqlOperator(f.Op)
	if err != nil {
		return "", nil, err
	}

	switch c.typ {
	case colBigint, colInt:
		// An integer column compared against a fractional or non-numeric
		// literal is a mistake worth naming here: left to Postgres it becomes
		// "invalid input syntax for type bigint", which does not say which
		// column or which value.
		if err := requireIntegerLiteral(f); err != nil {
			return "", nil, err
		}
		cast, bits := "bigint", 64
		if c.typ == colInt {
			cast, bits = "int", 32
		}
		// Checked here because the driver fails to encode an oversized value
		// before Postgres ever sees it.
		if _, err := strconv.ParseInt(f.Value, 10, bits); err != nil {
			return "", nil, fmt.Errorf("query: %s is a %d-bit integer column and %q is out of range",
				c.name, bits, f.Value)
		}
		return fmt.Sprintf("%s %s $%d::%s", c.name, op, idx, cast), f.Value, nil

	case colNumeric:
		if err := requireNumericLiteral(f); err != nil {
			return "", nil, err
		}
		// The value is bound as text and cast: NUMERIC values here are far too
		// large for any Go numeric type to carry safely, so they stay strings
		// end to end.
		return fmt.Sprintf("%s %s $%d::numeric", c.name, op, idx), f.Value, nil

	case colText:
		if f.Literal != LiteralString {
			return "", nil, fmt.Errorf(
				"query: %s is a text column; compare it with a quoted string literal, as in %s %s '%s'",
				c.name, c.name, op, f.Value)
		}
		// No cast: the parameter is text and so is the column, which is what
		// makes ordering comparisons on text work.
		value := f.Value
		if f.Op == OpEq || f.Op == OpNeq {
			value = storedHexCase(c.name, value)
		}
		return fmt.Sprintf("%s %s $%d", c.name, op, idx), value, nil

	case colTimestamp:
		if f.Literal != LiteralString {
			return "", nil, fmt.Errorf(
				"query: %s is a timestamp column; compare it with a quoted timestamp literal, as in %s %s '2024-01-01T00:00:00Z'",
				c.name, c.name, op)
		}
		// The inner ::text pins the parameter's own inferred type to text, so
		// the driver sends the literal as a string and parsing it is
		// unambiguously Postgres's job. (pgx v5 also handles a plain
		// $n::timestamptz here — this is not working around a driver failure,
		// it is keeping the encoding independent of which Go type the driver
		// decides a timestamp parameter wants.)
		return fmt.Sprintf("%s %s $%d::text::timestamptz", c.name, op, idx), f.Value, nil

	case colBool:
		// Bound as a real Go bool rather than as text, so no cast is needed
		// and the driver encodes exactly what Postgres expects.
		b, err := parseBoolLiteral(f)
		if err != nil {
			return "", nil, err
		}
		return fmt.Sprintf("%s %s $%d", c.name, op, idx), b, nil
	}

	// A column whose Postgres type this layer has no comparison rules for.
	// Selecting it is still fine — reading a value needs no type knowledge —
	// so this refuses the filter, not the column.
	return "", nil, fmt.Errorf(
		"query: %s has Postgres type %q, which this query layer cannot compare against a literal; "+
			"it can still be listed in the SELECT list", c.name, c.pgType)
}

// storedHexCase respells a hex value the way the indexer wrote it — addresses
// EIP-55 checksummed, hashes lowercase — so equality is case-blind while the
// column stays bare and its index usable. Anything else is returned unchanged.
func storedHexCase(column, value string) string {
	lower := strings.ToLower(value)
	if !strings.HasPrefix(lower, "0x") {
		return value
	}
	switch column {
	case "pool_address", "sender":
		if common.IsHexAddress(lower) {
			return common.HexToAddress(lower).Hex()
		}
	case "block_hash", "parent_hash", "tx_hash":
		if b, err := hexutil.Decode(lower); err == nil && len(b) == common.HashLength {
			return lower
		}
	}
	return value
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

// parseBoolLiteral reads the quoted literal a boolean column is compared
// against. The grammar has no true/false keywords — inventing them for a
// column type the base schema does not even have would be grammar for its own
// sake — so a boolean is written the way Postgres itself accepts it as text:
// 'true' or 'false'.
func parseBoolLiteral(f Filter) (bool, error) {
	if f.Literal == LiteralString {
		switch strings.ToLower(f.Value) {
		case "true", "t", "yes", "on":
			return true, nil
		case "false", "f", "no", "off":
			return false, nil
		}
	}
	return false, fmt.Errorf("query: %s is a boolean column; compare it with 'true' or 'false', got %q",
		f.Column, f.Value)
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
