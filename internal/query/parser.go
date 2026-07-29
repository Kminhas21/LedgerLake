// Package query is LedgerLake's read-only SQL surface: a hand-written
// parser for one small statement shape, plus an executor that turns the
// parsed form into a parameterised Postgres query against swap_events.
//
// The supported grammar is deliberately tiny, and this file is the whole of
// it:
//
//	SELECT <col_list | *>
//	FROM swap_events
//	[WHERE <col> <op> <literal> [AND <col> <op> <literal> ...]]
//	[AS OF <block_number>]
//
// Operators are =, !=, <, <=, > and >=. Literals are numbers (including
// negative and fractional ones) and single-quoted strings. There is no OR,
// no parentheses, no ORDER BY, no LIMIT, no JOIN and no aggregate — results
// always come back ordered by (block_number, log_index), which is the only
// ordering this append-only table is ever read in.
//
// # What AS OF means here, and what it does not
//
// `AS OF <block>` means: the canonical chain as it stands right now,
// truncated at that height. It does not mean "the table as the database
// believed it when that block was the tip". A row that was canonical at
// height N and has since been orphaned by a reorg does not reappear in an
// `AS OF N` query — the executor reads swap_events.status as it is today,
// and today the chain says that row lost. This is the same distinction
// store.TableAsOfBlock documents at length, and for the same reason: it is a
// useful and honest question, but it is not Delta Lake's VERSION AS OF, and
// this project must not claim that it is.
//
// # Why the parser is hand-written, and shaped like this
//
// It is a recursive-descent parser, which is the plainest possible way to
// write one: the grammar above has one production per function
// (parseQuery, parseColumns, parseFilters, parseOp), each function consumes
// exactly the tokens its production covers, and it returns as soon as it
// sees something that belongs to the next production. There is no table, no
// generated code and no backtracking, so the code reads in the same order as
// the grammar it implements. For a grammar this size that is the entire
// justification — a parser generator would be more machinery than the thing
// it parses.
//
// Parsing happens in two passes, which is worth naming because it is the
// reason the parser functions stay short. tokenize turns the raw text into a
// flat list of tokens (keyword, identifier, number, string, operator,
// punctuation), so the parser never looks at characters — it only ever asks
// "what kind is the next token?". Character-level worries such as "is `>=`
// one operator or two?" and "where does this string literal end?" are all
// settled before the parser starts.
package query

import (
	"fmt"
	"strconv"
	"strings"
)

// Op is a comparison operator in a WHERE clause.
type Op int

const (
	OpEq Op = iota
	OpNeq
	OpLt
	OpLte
	OpGt
	OpGte
)

// String makes Op readable in error messages and test failures.
func (o Op) String() string {
	switch o {
	case OpEq:
		return "="
	case OpNeq:
		return "!="
	case OpLt:
		return "<"
	case OpLte:
		return "<="
	case OpGt:
		return ">"
	case OpGte:
		return ">="
	}
	return fmt.Sprintf("Op(%d)", int(o))
}

// LiteralKind records how a filter's value was written: quoted or not.
//
// It exists because Postgres cares. `tx_hash > '0xabc'` is a text
// comparison and `tick > -5` is a numeric one, and the executor has to
// build a different comparison for each — so the parser must remember which
// one the user wrote rather than leaving the executor to guess from the
// characters in Value. Guessing is exactly how '123' (a legitimate text
// value) turns into a silent numeric comparison.
type LiteralKind int

const (
	LiteralNumber LiteralKind = iota
	LiteralString
)

// String makes LiteralKind readable in test failures.
func (l LiteralKind) String() string {
	if l == LiteralString {
		return "string"
	}
	return "number"
}

// Filter is one `<column> <op> <literal>` conjunct of a WHERE clause. The
// filters of a Query are always ANDed together; the grammar has no OR.
type Filter struct {
	Column  string
	Op      Op
	Value   string
	Literal LiteralKind
}

// Query is a parsed statement.
//
// AsOfBlock is paired with HasAsOf rather than standing alone, because 0 is
// a meaningful height: `AS OF 0` asks for the chain before anything existed
// and must return no rows. With only AsOfBlock, that query is
// indistinguishable from one that never mentioned AS OF at all, and any
// executor written against `if q.AsOfBlock > 0` answers it by returning the
// entire table — the widest possible wrong answer to the narrowest possible
// question.
type Query struct {
	Columns   []string // exactly []string{"*"} for SELECT *
	Table     string
	Filters   []Filter
	AsOfBlock uint64
	HasAsOf   bool
}

// Parse turns SQL text into a *Query, or reports why it could not.
//
// Parse validates only the shape of the statement — that it is a SELECT
// this package supports. It does not know which columns swap_events has, and
// deliberately does not: that is the executor's job, and Execute repeats
// every check it needs rather than trusting that its *Query came from here
// (Query is exported, so a caller can build one by hand).
func Parse(sql string) (*Query, error) {
	tokens, err := tokenize(sql)
	if err != nil {
		return nil, err
	}
	if len(tokens) == 0 {
		return nil, fmt.Errorf("query: empty query")
	}

	p := &parser{tokens: tokens}
	q, err := p.parseQuery()
	if err != nil {
		return nil, err
	}
	// Reaching the end of the grammar is not the same as reaching the end of
	// the input. Without this check `SELECT * FROM swap_events LIMIT 5` parses
	// "successfully" and silently drops the LIMIT, which is a wrong answer
	// dressed up as a right one.
	if t := p.peek(); t != nil {
		return nil, fmt.Errorf("query: unexpected trailing input %q at offset %d "+
			"(this grammar supports SELECT ... FROM ... [WHERE ...] [AS OF ...] and nothing else)",
			t.raw, t.pos)
	}
	return q, nil
}

// ---------------------------------------------------------------------------
// Tokenizer
// ---------------------------------------------------------------------------

// tokenKind labels a token. Keywords get one kind each — the kind *is* the
// keyword — rather than being lumped in with identifiers, so the parser can
// say `expect(kwFrom)` and be done. The alternative (one "ident" kind, with
// the parser comparing token values against "FROM") works too, but mixing
// the two approaches is how a parser ends up checking for a keyword kind
// that the tokenizer never emits, and every such check fails silently
// against every input.
//
// The kind's string form doubles as its name in error messages.
type tokenKind string

const (
	kindIdent  tokenKind = "identifier"
	kindNumber tokenKind = "number"
	kindString tokenKind = "string literal"
	kindOp     tokenKind = "operator"
	kindComma  tokenKind = "','"
	kindStar   tokenKind = "'*'"

	kwSelect tokenKind = "SELECT"
	kwFrom   tokenKind = "FROM"
	kwWhere  tokenKind = "WHERE"
	kwAnd    tokenKind = "AND"
	kwAs     tokenKind = "AS"
	kwOf     tokenKind = "OF"
)

// keywords maps an upper-cased word to its kind. A word in this table is
// always a keyword and can never be used as a column or table name — none of
// swap_events' columns collide with it, and reserving them keeps the
// tokenizer from having to know what a column is.
var keywords = map[string]tokenKind{
	"SELECT": kwSelect,
	"FROM":   kwFrom,
	"WHERE":  kwWhere,
	"AND":    kwAnd,
	"AS":     kwAs,
	"OF":     kwOf,
}

// token is one lexical unit.
//
// val is the normalised value the parser and executor use: identifiers are
// folded to lower case (matching how Postgres folds unquoted names, so
// `Pool_Address` and `pool_address` are the same column), keywords are
// folded to upper case, and string literals keep their contents exactly as
// written because they are data, not names.
//
// raw is the original text, kept solely so error messages can quote what the
// user actually typed. Reporting `"order"` for input the user wrote as
// `ORDER` makes them hunt for a token that is not on their screen.
type token struct {
	kind tokenKind
	val  string
	raw  string
	pos  int // byte offset of the token's first character
}

// tokenize splits SQL text into tokens.
func tokenize(s string) ([]token, error) {
	// The grammar is ASCII-only, and this rejects everything else up front
	// rather than letting it through to be misread later. It matters because
	// the obvious character classification — unicode.IsLetter(rune(b)) on a
	// *byte* — is wrong on exactly this input: a multi-byte UTF-8 character
	// arrives as two or more bytes each >= 0x80, and rune(b) turns each one
	// into a separate Latin-1 code point that IsLetter cheerfully accepts. A
	// column name containing 'é' would tokenize as an identifier made of
	// mojibake instead of failing. Deciding "ASCII only" explicitly, in one
	// place, is both the honest scope and the simplest thing to verify.
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return nil, fmt.Errorf("query: non-ASCII byte at offset %d; this SQL grammar is ASCII-only", i)
		}
	}

	var out []token
	i := 0
	for i < len(s) {
		c := s[i]
		switch {
		case isSpace(c):
			i++

		case c == '\'':
			// A string literal runs to the next single quote. There is no
			// escape syntax: nothing this table stores (addresses, tx hashes,
			// confidence tiers) contains a quote, and inventing an escape
			// nobody needs is more grammar to get wrong. Note the literal's
			// contents never reach the SQL text anyway — the executor binds
			// them as parameters — so quoting rules here are a parsing
			// question, not a safety one.
			j := i + 1
			for j < len(s) && s[j] != '\'' {
				j++
			}
			if j >= len(s) {
				return nil, fmt.Errorf("query: unterminated string literal starting at offset %d", i)
			}
			body := s[i+1 : j]
			out = append(out, token{kind: kindString, val: body, raw: s[i : j+1], pos: i})
			i = j + 1

		case isLetter(c) || c == '_':
			j := i
			for j < len(s) && (isLetter(s[j]) || isDigit(s[j]) || s[j] == '_') {
				j++
			}
			word := s[i:j]
			if kind, ok := keywords[strings.ToUpper(word)]; ok {
				out = append(out, token{kind: kind, val: strings.ToUpper(word), raw: word, pos: i})
			} else {
				out = append(out, token{kind: kindIdent, val: strings.ToLower(word), raw: word, pos: i})
			}
			i = j

		case isDigit(c) || c == '-':
			// A leading '-' is part of the literal, not an arithmetic
			// operator: this grammar has no arithmetic, and negative numbers
			// are unavoidable in this data. One side of every Uniswap swap is
			// negative (amount0/amount1 are signed NUMERICs), and `tick` is
			// signed and frequently below zero, so `WHERE tick < -5` is an
			// ordinary query rather than an edge case.
			tok, next, err := scanNumber(s, i)
			if err != nil {
				return nil, err
			}
			out = append(out, tok)
			i = next

		case c == '>' || c == '<' || c == '=' || c == '!':
			op := string(c)
			// Two-character operators must be consumed whole. Taking only the
			// first character would silently turn `>=` into `>` plus a stray
			// `=`, which is a different query rather than a parse error.
			if i+1 < len(s) && s[i+1] == '=' {
				op += "="
			}
			if op == "!" {
				return nil, fmt.Errorf("query: '!' at offset %d must be part of '!='", i)
			}
			out = append(out, token{kind: kindOp, val: op, raw: op, pos: i})
			i += len(op)

		case c == ',':
			out = append(out, token{kind: kindComma, val: ",", raw: ",", pos: i})
			i++

		case c == '*':
			out = append(out, token{kind: kindStar, val: "*", raw: "*", pos: i})
			i++

		default:
			return nil, fmt.Errorf("query: unexpected character %q at offset %d", string(c), i)
		}
	}
	return out, nil
}

// scanNumber reads a numeric literal starting at i: an optional '-', then
// digits, then optionally a '.' and more digits. It returns the token and
// the offset just past it.
func scanNumber(s string, i int) (token, int, error) {
	j := i
	if s[j] == '-' {
		j++
		if j >= len(s) || !isDigit(s[j]) {
			return token{}, 0, fmt.Errorf(
				"query: '-' at offset %d must be followed by a digit; this grammar uses it only for negative numbers", i)
		}
	}
	for j < len(s) && isDigit(s[j]) {
		j++
	}
	if j < len(s) && s[j] == '.' {
		j++
		if j >= len(s) || !isDigit(s[j]) {
			return token{}, 0, fmt.Errorf("query: malformed number at offset %d: a decimal point needs digits after it", i)
		}
		for j < len(s) && isDigit(s[j]) {
			j++
		}
	}
	// Anything still adjacent that could have been part of a number means the
	// user wrote something like 1.2.3 or 12abc. Stopping quietly would split
	// it into a number plus a trailing token and report a confusing error
	// somewhere else.
	if j < len(s) && (s[j] == '.' || isLetter(s[j]) || s[j] == '_') {
		return token{}, 0, fmt.Errorf("query: malformed number at offset %d: %q", i, s[i:j+1])
	}
	text := s[i:j]
	return token{kind: kindNumber, val: text, raw: text, pos: i}, j, nil
}

// The three classifiers below are ASCII-only on purpose; see tokenize.
func isSpace(c byte) bool  { return c == ' ' || c == '\t' || c == '\n' || c == '\r' }
func isDigit(c byte) bool  { return c >= '0' && c <= '9' }
func isLetter(c byte) bool { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') }

// ---------------------------------------------------------------------------
// Parser
// ---------------------------------------------------------------------------

type parser struct {
	tokens []token
	pos    int
}

// peek returns the next token without consuming it, or nil at end of input.
func (p *parser) peek() *token {
	if p.pos >= len(p.tokens) {
		return nil
	}
	return &p.tokens[p.pos]
}

// at reports whether the next token has the given kind. It is peek's
// nil-safe form, and it is what the optional clauses (WHERE, AS OF) test.
func (p *parser) at(kind tokenKind) bool {
	t := p.peek()
	return t != nil && t.kind == kind
}

// expect consumes the next token if it has one of the given kinds, and
// otherwise reports what it wanted and what it found.
func (p *parser) expect(kinds ...tokenKind) (*token, error) {
	want := make([]string, len(kinds))
	for i, k := range kinds {
		want[i] = string(k)
	}
	wanted := strings.Join(want, " or ")

	t := p.peek()
	if t == nil {
		return nil, fmt.Errorf("query: expected %s, but the query ended", wanted)
	}
	for _, k := range kinds {
		if t.kind == k {
			p.pos++
			return t, nil
		}
	}
	return nil, fmt.Errorf("query: expected %s, found %q at offset %d", wanted, t.raw, t.pos)
}

// parseQuery is the top-level production: SELECT, FROM, then the two
// optional clauses in the one order the grammar allows.
func (p *parser) parseQuery() (*Query, error) {
	if _, err := p.expect(kwSelect); err != nil {
		return nil, err
	}
	cols, err := p.parseColumns()
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(kwFrom); err != nil {
		return nil, err
	}
	table, err := p.expect(kindIdent)
	if err != nil {
		return nil, err
	}

	q := &Query{Columns: cols, Table: table.val}

	if p.at(kwWhere) {
		p.pos++
		filters, err := p.parseFilters()
		if err != nil {
			return nil, err
		}
		q.Filters = filters
	}

	if p.at(kwAs) {
		p.pos++
		if _, err := p.expect(kwOf); err != nil {
			return nil, err
		}
		n, err := p.expect(kindNumber)
		if err != nil {
			return nil, err
		}
		// A block height is a count of blocks: never negative, never
		// fractional. The tokenizer happily produces "-1" and "10.5" because
		// those are legitimate literals elsewhere in the grammar, so the
		// narrowing happens here, where the meaning is known.
		block, err := strconv.ParseUint(n.val, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("query: AS OF needs a whole block number (a non-negative integer), got %q", n.raw)
		}
		q.AsOfBlock = block
		q.HasAsOf = true
	}

	return q, nil
}

// parseColumns reads either a lone '*' or a comma-separated identifier list.
func (p *parser) parseColumns() ([]string, error) {
	if p.at(kindStar) {
		p.pos++
		return []string{"*"}, nil
	}
	var cols []string
	for {
		t, err := p.expect(kindIdent)
		if err != nil {
			return nil, err
		}
		cols = append(cols, t.val)
		if !p.at(kindComma) {
			return cols, nil
		}
		p.pos++ // consume the comma and go round for the next column
	}
}

// parseFilters reads one or more `<column> <op> <literal>` conjuncts joined
// by AND. It stops at the first token that is not AND, which is how the
// optional AS OF clause after it gets its turn.
func (p *parser) parseFilters() ([]Filter, error) {
	var out []Filter
	for {
		col, err := p.expect(kindIdent)
		if err != nil {
			return nil, err
		}
		op, err := p.parseOp()
		if err != nil {
			return nil, err
		}
		lit, err := p.expect(kindString, kindNumber)
		if err != nil {
			return nil, err
		}
		kind := LiteralNumber
		if lit.kind == kindString {
			kind = LiteralString
		}
		out = append(out, Filter{Column: col.val, Op: op, Value: lit.val, Literal: kind})

		if !p.at(kwAnd) {
			return out, nil
		}
		p.pos++
	}
}

// parseOp maps an operator token onto its Op.
func (p *parser) parseOp() (Op, error) {
	t, err := p.expect(kindOp)
	if err != nil {
		return 0, err
	}
	switch t.val {
	case "=":
		return OpEq, nil
	case "!=":
		return OpNeq, nil
	case "<":
		return OpLt, nil
	case "<=":
		return OpLte, nil
	case ">":
		return OpGt, nil
	case ">=":
		return OpGte, nil
	}
	// Unreachable while the tokenizer emits only the six operators above; it
	// is here so that adding a seventh to the tokenizer and forgetting it
	// here is an error rather than a silent OpEq.
	return 0, fmt.Errorf("query: unsupported operator %q at offset %d", t.raw, t.pos)
}
