#!/usr/bin/env bash
#
# Applies every migration in migrations/ to the Postgres database named by
# DATABASE_URL, via `docker exec` into the ledgerlake-postgres container --
# not a host `psql` binary. That matters on the human partner's machine
# specifically: this is Windows, and there is no guarantee `psql` is
# installed there.
#
# Deliberately `docker exec` on a fixed container name, not `docker compose
# exec` on a compose service name: this project already has exactly one dev
# Postgres, container ledgerlake-postgres (see docker-compose.yml's
# container_name comment on the postgres service), which on a machine
# that's run this project before is very likely already running, started
# long before this script and outside of this compose project entirely.
# `docker compose exec postgres` only finds containers this specific compose
# invocation started; a plain `docker exec ledgerlake-postgres` finds it
# either way, so this script behaves identically whether run_local.sh just
# created that container or it was already sitting there from yesterday.
#
# Usage:
#   ./scripts/migrate.sh
#
# Reads DATABASE_URL from the environment, falling back to .env if present.
# scripts/env_precedence_test.sh checks that order.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

# --- configuration -----------------------------------------------------

# .env is optional (an operator may already have exported everything, e.g.
# CI), and supplies DATABASE_URL so nobody has to type their DSN twice.
# `source` overwrites variables the caller already exported, so the caller's
# DATABASE_URL is saved first and put back afterwards: it wins over .env.
# `set -a` exports every variable .env defines for the rest of this script.
caller_database_url="${DATABASE_URL:-}"
if [ -f .env ]; then
  set -a
  # shellcheck disable=SC1091
  source .env
  set +a
fi
DATABASE_URL="${caller_database_url:-${DATABASE_URL:-}}"

: "${DATABASE_URL:?DATABASE_URL is not set. Copy .env.example to .env and fill it in, or export DATABASE_URL yourself.}"

# The container to exec into. Overridable so a caller pointed at a
# differently-named container (or a hand-rolled Postgres) is not stuck --
# but the default matches docker-compose.yml's container_name, so nobody
# needs to know this variable exists for the common case.
PG_CONTAINER="${MIGRATE_PG_CONTAINER:-ledgerlake-postgres}"

if ! docker ps --format '{{.Names}}' | grep -qx "${PG_CONTAINER}"; then
  echo "migrate.sh: no running container named '${PG_CONTAINER}'." >&2
  echo "Start it with ./scripts/run_local.sh (or: docker compose up -d postgres)." >&2
  exit 1
fi

# --- discover migrations -------------------------------------------------
#
# Globbed and sorted, not hardcoded. A hardcoded list is exactly how this
# project's plan brief for this script once fell out of date: it named
# 001, 002, and a "003_views" that never existed, silently skipping the
# real 003 (commit_log_restore) and 004 (views) -- both of which
# store.VerifySchema refuses to start the indexer or the API without. A
# migration added after this script is written must be picked up
# automatically, not require someone to remember to edit this file too.
shopt -s nullglob
migration_files=(migrations/*.up.sql)
shopt -u nullglob

if [ "${#migration_files[@]}" -eq 0 ]; then
  echo "migrate.sh: no migrations/*.up.sql found -- nothing to apply. Run this from the repo root." >&2
  exit 1
fi

# Sort explicitly rather than trusting glob order: it happens to already be
# lexicographic on every shell this project runs on, but a script an
# operator is told to trust on faith should not depend on "happens to be."
IFS=$'\n' sorted=($(printf '%s\n' "${migration_files[@]}" | sort))
unset IFS

# Printed with the password replaced by ****, and with the query string
# already stripped. The credential in the default DSN is ledger:ledger, a
# local-only value sitting in plain sight in .env.example and
# docker-compose.yml -- but this line is what appears in a terminal
# screenshot, and echoing a plaintext password is a habit worth not having
# regardless of which password it is. The real DATABASE_URL still reaches
# psql below, unmodified; only what is displayed changes.
redacted_dsn="$(printf '%s' "${DATABASE_URL%%\?*}" | sed -E 's#://([^:/@]+):[^@]*@#://\1:****@#')"

echo "migrate.sh: applying ${#sorted[@]} migration(s) to ${redacted_dsn} via the '${PG_CONTAINER}' container..."

# --- apply -----------------------------------------------------------
#
# Every migration below 003 was written to be re-runnable: 001 and 002 use
# CREATE TABLE/INDEX IF NOT EXISTS, 003 uses a transactional
# DROP-CONSTRAINT-IF-EXISTS / ADD-CONSTRAINT pair, and 004 uses CREATE
# TABLE/INDEX IF NOT EXISTS again -- each one followed by a postcondition
# check (see the migration files themselves) that fails loudly if the guard
# clause silently skipped real work that still needed to happen. That is
# what makes running this script a second time safe: it is a clean no-op,
# not a script that half-applies and leaves a database the binaries refuse
# to start against. `-v ON_ERROR_STOP=1` is what makes a genuine failure
# (a typo in a migration, a permissions problem, Postgres not actually
# up) surface as a non-zero exit instead of psql happily reporting success
# after silently rolling back.
#
# `-i` on `docker exec` (not `-it`) is the plain-`docker` equivalent of
# `docker compose exec -T`: no pseudo-tty, which is what allows piping the
# migration file in over stdin (`-f -`) instead of needing the file to exist
# inside the container's own filesystem. `psql` is given DATABASE_URL
# directly rather than separate -U/-d flags: since this always execs
# *inside* the postgres container itself, "localhost" inside that connection
# string reaches the very Postgres server the exec landed in, regardless of
# what host port docker-compose.yml maps 5432 to -- so this does not need to
# know or duplicate POSTGRES_USER/DB from the compose file, it just reuses
# the same DSN the Go binaries already use.
#
# `cat "${f}" | docker exec -i ...` here, not `docker exec -i ... < "${f}"`.
# That is not stylistic. On this project's actual Windows/Git-Bash
# environment, redirecting a real file straight onto `docker exec -i`'s
# stdin (`< "${f}"`) reproducibly hung, with psql never even connecting
# (confirmed against pg_stat_activity while it hung); piping the same
# content through `cat` instead -- a real anonymous pipe rather than a
# duped file handle -- consistently got further and is the version this
# task's verification actually completed a run with (see the task-15
# report for the one environment-level exception: Docker Desktop itself
# degraded partway through this session's testing, independent of this
# fix, and is documented there rather than papered over here). Since the
# human partner on this project is on Windows too, this is not a
# hypothetical: do not "simplify" this back to `< "${f}"`.
for f in "${sorted[@]}"; do
  echo "  -> ${f}"
  if ! cat "${f}" | docker exec -i "${PG_CONTAINER}" psql "${DATABASE_URL}" -v ON_ERROR_STOP=1 -f -; then
    echo "migrate.sh: ${f} failed to apply. See the psql output above for the real cause." >&2
    exit 1
  fi
done

echo "migrate.sh: done. All migrations applied (or already were)."
