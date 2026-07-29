package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

// maxIdentLength caps how long a table or column name may be. Postgres
// itself has this limit (NAMEDATALEN - 1, 63 bytes by default): anything
// longer is silently truncated rather than rejected, which would let two
// different names the caller thinks are distinct collide on the same
// physical column. Refusing early makes that impossible instead of merely
// unlikely.
const maxIdentLength = 63

// allowedColumnTypes is the complete set of column types AddColumn will
// emit. It exists because table and column names are not the only thing
// interpolated into the ALTER TABLE statement below — colType is too, and
// unlike the identifiers there is no `isSafeIdent`-style character filter
// that makes a type expression safe. "NUMERIC" and "NUMERIC; DROP TABLE
// swap_events" both pass any check built from allowed characters, because
// injection through a type expression doesn't need quotes or special
// characters at all in general — but concretely, it's the semicolon
// statement separator that turns this into a second statement, so even a
// character allowlist admitting semicolons would be enough to open this
// hole back up.
//
// The only safe way to accept a type from a caller is to not accept
// arbitrary text at all: look up what they asked for in a fixed table and
// emit the table's own string, never theirs. That is what this map is —
// matching is case-insensitive (so "numeric" and "NUMERIC" both resolve),
// but the value written into SQL always comes from the map, never from the
// argument. A caller cannot get a byte into the generated statement that
// this file did not put there itself.
//
// The set is deliberately small and, just as deliberately, contains no
// constraint syntax (NOT NULL, DEFAULT, CHECK, REFERENCES) — see AddColumn's
// comment for why a widened column must always be nullable.
var allowedColumnTypes = map[string]string{
	"NUMERIC":     "NUMERIC",
	"TEXT":        "TEXT",
	"BIGINT":      "BIGINT",
	"INT":         "INT",
	"BOOLEAN":     "BOOLEAN",
	"TIMESTAMPTZ": "TIMESTAMPTZ",
}

// AddColumn widens table by one nullable column and records the change in
// commit_log as a 'schema_change' version, so a table's schema history
// lives in the same version log as its data history.
//
// # Why this has to build SQL by hand
//
// database/sql's placeholder parameters ($1, $2, ...) bind *values* into a
// prepared statement; they cannot stand in for a table or column name —
// Postgres would try to bind the identifier as a string literal, not
// splice it into the statement's structure, and "ALTER TABLE $1" is not
// legal SQL at all. There is no parameterized way to say "add a column
// named by this variable." Every driver-level API forces this same choice:
// identifiers that vary at runtime must be interpolated into the SQL text.
//
// That is what makes table, col and colType a SQL injection surface the
// moment they come from a caller, and it is why the two defenses below
// exist: isSafeIdent restricts the identifiers to a character set that
// cannot close a string, open a comment, or start a second statement, and
// allowedColumnTypes replaces the type argument with a looked-up constant
// instead of trusting the argument at all (see its comment for why a
// character filter alone would not have been enough there).
//
// # Why every added column must be nullable
//
// swap_events is append-only and, in production, never empty by the time
// this runs. `ALTER TABLE ... ADD COLUMN t NOT NULL` with no DEFAULT fails
// outright against a non-empty table — Postgres has no value to backfill
// existing rows with — so accepting NOT NULL or a DEFAULT/CHECK/REFERENCES
// clause here would mean AddColumn either breaks on the table it exists to
// evolve, or silently succeeds against an empty test table and then breaks
// the first time it runs for real. allowedColumnTypes only ever contains
// bare type names for exactly this reason: every column AddColumn can add
// is nullable, unconditionally, by construction rather than by convention.
//
// # Why a duplicate call is not a second version
//
// AddColumn checks information_schema.columns, inside tx, before touching
// the schema. If the column is already there, it returns (0, false, nil):
// no ALTER runs and no commit_log row is written. This mirrors the
// append/restore distinction migration 003 exists for — a version row must
// correspond to a real change, so calling AddColumn twice for the same
// column must add the column once and log it once, not twice. The three
// return values are:
//
//   - (version, true, nil)  — the column did not exist; it was added, and
//     version is the new commit_log row's version_id.
//   - (0, false, nil)       — the column already existed; nothing happened.
//   - (0, false, err)       — validation or the DDL itself failed.
//
// A caller that only checks err would still work (the zero version is
// never a valid one — commit_log's version_id is a BIGSERIAL starting at
// 1), but the bool makes "nothing needed to change" explicit rather than
// indistinguishable from "the first call already ran".
//
// The existence check and the ALTER run inside the same transaction, so a
// concurrent AddColumn for the same column from another session cannot
// produce a false "added": Postgres takes an ACCESS EXCLUSIVE lock for the
// ALTER, so a second, concurrent caller either observes the finished
// column in its own existence check (and reports (0, false, nil), same as
// any other duplicate call), or is blocked until the first commits and
// then sees it. What cannot happen is both callers believing they were the
// one who added it.
func (s *Store) AddColumn(ctx context.Context, tx *sql.Tx, table, col, colType string) (version int64, added bool, err error) {
	if !isSafeIdent(table) {
		return 0, false, fmt.Errorf("store: unsafe table identifier %q", table)
	}
	if !isSafeIdent(col) {
		return 0, false, fmt.Errorf("store: unsafe column identifier %q", col)
	}
	canonicalType, ok := allowedColumnTypes[strings.ToUpper(strings.TrimSpace(colType))]
	if !ok {
		return 0, false, fmt.Errorf("store: column type %q is not in the allowed set (NUMERIC, TEXT, BIGINT, INT, BOOLEAN, TIMESTAMPTZ)", colType)
	}

	// Postgres folds unquoted identifiers to lowercase before storing them
	// in the catalog (this is why "AddColumn" and "ADDCOLUMN" collide, and
	// why information_schema.columns.column_name is always lowercase for a
	// column created this way). The ALTER below emits table/col unquoted,
	// so the existence check must fold to lowercase too, or a caller who
	// passed "UsdValue" would never match the "usdvalue" Postgres actually
	// created — and AddColumn would think it can add the same column
	// forever.
	exists, err := columnExists(ctx, tx, strings.ToLower(table), strings.ToLower(col))
	if err != nil {
		return 0, false, err
	}
	if exists {
		return 0, false, nil
	}

	_, err = tx.ExecContext(ctx, fmt.Sprintf(
		`ALTER TABLE %s ADD COLUMN %s %s`, table, col, canonicalType))
	if err != nil {
		return 0, false, fmt.Errorf("store: add column: %w", err)
	}

	// affected_row_count is 0: a schema change touches no swap_events rows
	// (existing rows simply gain a NULL in the new column, which is not a
	// write RecordCommit's affected-row accounting is meant to describe).
	id, err := RecordCommit(ctx, tx, table, "schema_change", nil, nil, 0, nil)
	if err != nil {
		return 0, false, err
	}
	return id, true, nil
}

// columnExists reports whether table already has a column named col,
// reading information_schema.columns inside tx so that a column added
// earlier in the same, still-open transaction is visible — Postgres's
// system catalogs reflect uncommitted DDL to the transaction that issued
// it, which is exactly what lets two AddColumn calls in one transaction
// see each other.
func columnExists(ctx context.Context, tx *sql.Tx, table, col string) (bool, error) {
	var count int
	err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM information_schema.columns
		WHERE table_name = $1 AND column_name = $2
	`, table, col).Scan(&count)
	if err != nil {
		return false, fmt.Errorf("store: check column existence: %w", err)
	}
	return count > 0, nil
}

// isSafeIdent reports whether s is safe to interpolate, unquoted, into a
// SQL statement as a table or column name.
//
// The character set is deliberately narrow: letters, digits and
// underscore, first character not a digit. That is stricter than Postgres
// itself allows (which would permit far more via double-quoting), but
// nothing this project needs to name requires more than that, and every
// character excluded here is exactly the kind that could close a string,
// end a statement, or open a comment if it ever reached the generated SQL.
// Refusing them outright is simpler to convince yourself of than trying to
// escape them correctly. maxIdentLength additionally refuses anything
// Postgres would silently truncate rather than reject.
func isSafeIdent(s string) bool {
	if s == "" || len(s) > maxIdentLength {
		return false
	}
	for i, c := range s {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c == '_':
			// always fine, in any position
		case c >= '0' && c <= '9':
			if i == 0 {
				// An unquoted identifier cannot start with a digit — "1foo"
				// parses as a number followed by an identifier, not as one
				// token. Refusing this here turns it into a clean input
				// error instead of a confusing DDL syntax error later.
				return false
			}
		default:
			return false
		}
	}
	return true
}
