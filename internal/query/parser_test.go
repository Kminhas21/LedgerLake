package query

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestParser_SimpleSelect is the brief's scenario: every clause of the
// grammar present at once.
func TestParser_SimpleSelect(t *testing.T) {
	q, err := Parse(`SELECT block_number, amount1 FROM swap_events WHERE pool_address = '0xabc' AS OF 1000`)
	require.NoError(t, err)
	assert.Equal(t, []string{"block_number", "amount1"}, q.Columns)
	assert.Equal(t, "swap_events", q.Table)
	assert.True(t, q.HasAsOf, "AS OF was written, so its presence must be recorded")
	assert.Equal(t, uint64(1000), q.AsOfBlock)
	require.Len(t, q.Filters, 1)
	assert.Equal(t, "pool_address", q.Filters[0].Column)
	assert.Equal(t, OpEq, q.Filters[0].Op)
	assert.Equal(t, "0xabc", q.Filters[0].Value)
	assert.Equal(t, LiteralString, q.Filters[0].Literal,
		"a quoted literal must be remembered as quoted — the executor compares text and numeric columns differently")
}

// TestParser_SelectStar covers the other half of the column list production.
func TestParser_SelectStar(t *testing.T) {
	q, err := Parse(`SELECT * FROM swap_events`)
	require.NoError(t, err)
	assert.Equal(t, []string{"*"}, q.Columns)
	assert.Equal(t, "swap_events", q.Table)
	assert.Empty(t, q.Filters)
	assert.False(t, q.HasAsOf)
}

// TestParser_KeywordsAreCaseInsensitiveAndIdentifiersFold pins the
// tokenizer's one normalisation rule: keywords match in any case, and
// identifiers are folded to lower case the way Postgres folds unquoted
// names, so the executor's column lookups only ever see one spelling.
func TestParser_KeywordsAreCaseInsensitiveAndIdentifiersFold(t *testing.T) {
	q, err := Parse(`select Block_Number from Swap_Events where Pool_Address = '0xABC' as of 7`)
	require.NoError(t, err)
	assert.Equal(t, []string{"block_number"}, q.Columns)
	assert.Equal(t, "swap_events", q.Table)
	require.Len(t, q.Filters, 1)
	assert.Equal(t, "pool_address", q.Filters[0].Column)
	assert.Equal(t, "0xABC", q.Filters[0].Value,
		"string literal contents are data, not identifiers, and must never be case-folded")
	assert.True(t, q.HasAsOf)
	assert.Equal(t, uint64(7), q.AsOfBlock)
}

// TestParser_MultipleAndFilters proves the AND loop keeps every conjunct in
// written order rather than stopping after the first.
func TestParser_MultipleAndFilters(t *testing.T) {
	q, err := Parse(`SELECT * FROM swap_events WHERE pool_address = '0xpool' AND block_number >= 100 AND tick != 0`)
	require.NoError(t, err)
	require.Len(t, q.Filters, 3)

	assert.Equal(t, Filter{Column: "pool_address", Op: OpEq, Value: "0xpool", Literal: LiteralString}, q.Filters[0])
	assert.Equal(t, Filter{Column: "block_number", Op: OpGte, Value: "100", Literal: LiteralNumber}, q.Filters[1])
	assert.Equal(t, Filter{Column: "tick", Op: OpNeq, Value: "0", Literal: LiteralNumber}, q.Filters[2])
}

// TestParser_EveryOperator walks all six operators. Two-character operators
// are the interesting case: a tokenizer that consumed only the first
// character would turn `>=` into `>` and leave a stray `=`, which is a wrong
// answer rather than an error.
func TestParser_EveryOperator(t *testing.T) {
	cases := []struct {
		text string
		want Op
	}{
		{"=", OpEq},
		{"!=", OpNeq},
		{"<", OpLt},
		{"<=", OpLte},
		{">", OpGt},
		{">=", OpGte},
	}
	for _, tc := range cases {
		t.Run(tc.text, func(t *testing.T) {
			q, err := Parse(`SELECT * FROM swap_events WHERE tick ` + tc.text + ` 42`)
			require.NoError(t, err)
			require.Len(t, q.Filters, 1)
			assert.Equal(t, tc.want, q.Filters[0].Op)
			assert.Equal(t, "42", q.Filters[0].Value,
				"the whole operator must be consumed, leaving the literal intact")
		})
	}
}

// TestParser_NegativeNumericLiterals is not a nicety: one side of every
// Uniswap swap is negative, and `tick` is routinely below zero, so a parser
// that cannot read a minus sign cannot express the most ordinary queries
// this table has.
func TestParser_NegativeNumericLiterals(t *testing.T) {
	q, err := Parse(`SELECT * FROM swap_events WHERE tick < -5 AND amount0 > -1000`)
	require.NoError(t, err)
	require.Len(t, q.Filters, 2)
	assert.Equal(t, "-5", q.Filters[0].Value)
	assert.Equal(t, LiteralNumber, q.Filters[0].Literal)
	assert.Equal(t, "-1000", q.Filters[1].Value)
	assert.Equal(t, LiteralNumber, q.Filters[1].Literal)
}

// TestParser_FractionalNumericLiteral covers the other shape a NUMERIC
// column can be compared against.
func TestParser_FractionalNumericLiteral(t *testing.T) {
	q, err := Parse(`SELECT * FROM swap_events WHERE amount1 <= -12.75`)
	require.NoError(t, err)
	require.Len(t, q.Filters, 1)
	assert.Equal(t, "-12.75", q.Filters[0].Value)
	assert.Equal(t, LiteralNumber, q.Filters[0].Literal)
}

// TestParser_AsOfZeroIsNotTheSameAsNoAsOf is the whole reason Query carries
// HasAsOf. `AS OF 0` means "the chain before anything existed" and must be
// distinguishable from a query that never asked for a height at all —
// otherwise the executor reads the zero value and silently returns
// everything.
func TestParser_AsOfZeroIsNotTheSameAsNoAsOf(t *testing.T) {
	withZero, err := Parse(`SELECT * FROM swap_events AS OF 0`)
	require.NoError(t, err)
	assert.True(t, withZero.HasAsOf, "AS OF 0 is an AS OF clause")
	assert.Equal(t, uint64(0), withZero.AsOfBlock)

	without, err := Parse(`SELECT * FROM swap_events`)
	require.NoError(t, err)
	assert.False(t, without.HasAsOf, "a query with no AS OF must not look like AS OF 0")
	assert.Equal(t, uint64(0), without.AsOfBlock)
}

// TestParser_Errors covers every way the supported grammar can be violated.
// Each case asserts on a fragment of the message as well as on the error
// being non-nil: an error that does not say what went wrong is barely better
// than none, and this layer is about to be exposed over HTTP.
func TestParser_Errors(t *testing.T) {
	cases := []struct {
		name    string
		input   string
		wantMsg string
	}{
		{
			name:    "empty input",
			input:   "   ",
			wantMsg: "empty query",
		},
		{
			name:    "unterminated string literal",
			input:   `SELECT * FROM swap_events WHERE pool_address = '0xabc`,
			wantMsg: "unterminated string literal",
		},
		{
			name:    "trailing garbage after a complete query",
			input:   `SELECT * FROM swap_events AS OF 100 LIMIT 5`,
			wantMsg: "unexpected trailing input",
		},
		{
			name:    "missing FROM",
			input:   `SELECT block_number swap_events`,
			wantMsg: "expected FROM",
		},
		{
			name:    "operator with no right-hand side",
			input:   `SELECT * FROM swap_events WHERE tick >`,
			wantMsg: "the query ended",
		},
		{
			name:    "filter with no operator",
			input:   `SELECT * FROM swap_events WHERE tick 5`,
			wantMsg: "expected operator",
		},
		{
			name:    "non-ASCII input",
			input:   `SELECT * FROM swap_events WHERE sender = 'Ω'`,
			wantMsg: "ASCII",
		},
		{
			name:    "bare minus sign",
			input:   `SELECT * FROM swap_events WHERE tick > -`,
			wantMsg: "followed by a digit",
		},
		{
			name:    "malformed number",
			input:   `SELECT * FROM swap_events WHERE amount0 > 1.2.3`,
			wantMsg: "malformed number",
		},
		{
			name:    "unsupported character",
			input:   `SELECT * FROM swap_events WHERE tick = 5;`,
			wantMsg: "unexpected character",
		},
		{
			name:    "AS without OF",
			input:   `SELECT * FROM swap_events AS 100`,
			wantMsg: "expected OF",
		},
		{
			name:    "AS OF with a non-integer height",
			input:   `SELECT * FROM swap_events AS OF 10.5`,
			wantMsg: "whole block number",
		},
		{
			name:    "AS OF with a negative height",
			input:   `SELECT * FROM swap_events AS OF -1`,
			wantMsg: "whole block number",
		},
		{
			name:    "dangling AND",
			input:   `SELECT * FROM swap_events WHERE tick > 1 AND`,
			wantMsg: "the query ended",
		},
		{
			name:    "trailing comma in the column list",
			input:   `SELECT block_number, FROM swap_events`,
			wantMsg: "expected identifier",
		},
		{
			name:    "no table name",
			input:   `SELECT block_number FROM`,
			wantMsg: "the query ended",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q, err := Parse(tc.input)
			require.Error(t, err, "this input is not in the supported grammar")
			assert.Nil(t, q, "a failed parse must not also hand back a query")
			assert.Contains(t, err.Error(), tc.wantMsg,
				"the message has to say what is wrong; got: %v", err)
		})
	}
}

// TestParser_ErrorsNameTheOffendingText checks that an error points at the
// input rather than describing the problem in the abstract.
func TestParser_ErrorsNameTheOffendingText(t *testing.T) {
	_, err := Parse(`SELECT * FROM swap_events WHERE tick > 1 ORDER BY tick`)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "ORDER", "the message must quote the token it choked on")
}
