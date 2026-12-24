#!/usr/bin/env bash
#
# Brings up local development infrastructure and applies migrations, so a
# fresh clone gets from "just cloned" to "database ready" in one command. It
# does NOT start the indexer or the API -- for local dev both binaries run
# on the host by design (see docker-compose.yml's top comment), not from the
# Dockerfile at the repo root (that exists only for deploy/k3s/, see that
# directory's README). This script tells you exactly what to run for those
# at the end, rather than implying `docker compose up` does it, which it
# does not.
#
# Order matters and is deliberate: postgres, then migrations, then
# Prometheus/Grafana as a best-effort last step whose failure is caught.
# The monitoring stack is the only part that depends on pulling images from
# Docker Hub, and under `set -e` a failed pull would otherwise abort the
# script before the migrations ran -- leaving a database that looks healthy
# and that every binary refuses to start against.
#
# Usage:
#   ./scripts/run_local.sh
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

# --- .env ----------------------------------------------------------------
#
# A fresh clone has no .env yet. Rather than fail immediately with a
# confusing "DATABASE_URL is not set", copy the example so this script (and
# everything after it) has something to work with, and tell the operator
# what still needs filling in -- their own RPC provider key, which nothing
# in this script can supply for them.
if [ ! -f .env ]; then
  echo "No .env found -- creating one from .env.example."
  echo "You still need to fill in BASE_WS_URL and BASE_HTTP_URL (a Base"
  echo "mainnet RPC key, e.g. from Alchemy or Infura) before the indexer"
  echo "will start; this script does not need them itself."
  cp .env.example .env
fi

# Exported (not just sourced) so migrate.sh, invoked as a separate process
# below, sees the same values without this script having to pass them
# explicitly -- and so DATABASE_URL is available for the "Ready" message at
# the end. A DATABASE_URL the caller already exported wins over .env's, the
# same rule migrate.sh follows.
caller_database_url="${DATABASE_URL:-}"
set -a
# shellcheck disable=SC1091
source .env
set +a
DATABASE_URL="${caller_database_url:-${DATABASE_URL:-}}"

: "${DATABASE_URL:?DATABASE_URL is not set and .env has none -- .env.example should have set it; did something delete the line?}"

# --- bring up postgres ---------------------------------------------------
#
# Postgres first and alone, before anything else is attempted. The database
# is the only service this script actually *needs*: without it there is no
# migrating and nothing to run the test suite or either binary against.
# Prometheus and Grafana are brought up further down, after the migrations,
# and their failure is explicitly not fatal -- see that section for why that
# ordering is load-bearing rather than cosmetic.
#
# postgres gets special handling here that prometheus/grafana don't need:
# docker-compose.yml pins the postgres service to container_name
# ledgerlake-postgres, which is *also* the name of this project's real,
# already-existing dev database on any machine that's run this project
# before -- the one holding real indexed data, next to the separate
# ledger_test database the test suite uses.
# If that container is already running (the common case after the first
# run) and this script still asked compose to bring up "postgres", compose
# would try to *create* a second container with the exact same name and
# fail outright with a naming conflict -- or, if it somehow didn't, the
# operator would have no way to tell which of two identically-named
# Postgres containers is the real one. So: check first, and only ever have
# one ledgerlake-postgres container, never a rival.
PG_CONTAINER="ledgerlake-postgres"

if docker ps --format '{{.Names}}' | grep -qx "${PG_CONTAINER}"; then
  echo "Found ${PG_CONTAINER} already running -- reusing it as the dev database"
  echo "instead of starting a second one. This is the same container the test"
  echo "suite and every other part of this project talk to; nothing about its"
  echo "data is touched by this script."
elif docker ps -a --format '{{.Names}}' | grep -qx "${PG_CONTAINER}"; then
  echo "Found ${PG_CONTAINER} (stopped) -- starting it directly so it keeps its"
  echo "existing data volume, instead of letting compose create a new container"
  echo "under the same name."
  docker start "${PG_CONTAINER}" >/dev/null
else
  echo "No ${PG_CONTAINER} container found -- first run on this machine."
  echo "Starting postgres (docker compose up -d postgres)..."
  docker compose up -d postgres
fi

# --- wait for postgres to actually accept connections --------------------
#
# `docker compose up -d` / `docker start` return as soon as the container
# process has started, which is well before Postgres has finished initdb
# and is actually accepting connections. A fixed `sleep N` is a guess: too
# short and migrate.sh fails with "connection refused" for a reason that
# has nothing to do with anything wrong with migrate.sh; too long and every
# run of this script wastes real time waiting past the point it needed to.
# Polling pg_isready *inside* the container with a bounded number of
# attempts gives an accurate "ready" the moment it is true, and a clear,
# actionable failure if it never becomes true at all. Plain `docker exec`
# on the container name, not `docker compose exec` on a service name, for
# the same reason migrate.sh does -- see that script's header comment: it
# works whether this container was just created above or was already
# running before this script started.
echo "Waiting for postgres to accept connections..."
pg_ready=false
for _ in $(seq 1 30); do
  if docker exec "${PG_CONTAINER}" pg_isready -U ledger -d ledger >/dev/null 2>&1; then
    pg_ready=true
    break
  fi
  sleep 1
done

if [ "${pg_ready}" != true ]; then
  echo "postgres did not become ready within 30s." >&2
  echo "Check what's wrong with: docker logs ${PG_CONTAINER}" >&2
  exit 1
fi
echo "postgres is ready."

# --- migrations ------------------------------------------------------
#
# Before observability, not after. This script runs under `set -euo
# pipefail`, so any command that exits non-zero aborts it -- and the
# monitoring stack is pulled from Docker Hub, which is the one step here
# that fails for reasons having nothing to do with this project (a CDN
# error, a rate limit, an offline laptop). When this ran first, a failed
# image pull killed the script *before* the database was migrated, and a
# newcomer following the README was left with a Postgres that looks fine and
# refuses every binary with "database schema is missing a required
# migration". The migration is the part that actually has to happen; a
# dashboard is not.
./scripts/migrate.sh

# --- observability, best effort ------------------------------------------
#
# Prometheus and Grafana are genuinely optional: nothing above needed them,
# and both binaries, the test suite and every endpoint work without them.
# So this section is explicitly allowed to fail without taking the script
# down with it -- `|| monitoring_ok=false` suppresses the non-zero exit that
# `set -e` would otherwise treat as fatal, and the summary below reports
# honestly which of the two outcomes happened rather than printing URLs for
# services that never started.
monitoring_ok=true
echo
echo "Starting prometheus and grafana (optional -- failure here is not fatal)..."
docker compose up -d prometheus grafana || monitoring_ok=false

# --- summary ---------------------------------------------------------
#
# Every line below is something an operator can actually copy-paste and
# run; nothing here implies `docker compose up` starts the application,
# because it does not -- see this file's top comment.
#
# DATABASE_URL is printed with its password redacted. The credential is
# ledger:ledger, a local-only default that is in .env.example and in
# docker-compose.yml in plain sight -- but this output is the thing that
# ends up in a terminal screenshot, and a screenshot showing a plaintext
# password teaches the wrong habit regardless of how worthless that
# particular password is.
redacted_dsn="$(printf '%s' "${DATABASE_URL}" | sed -E 's#://([^:/@]+):[^@]*@#://\1:****@#')"

cat <<EOF

Ready.

The database is up and migrated:
  - Postgres:    localhost:5432  (DATABASE_URL: ${redacted_dsn})
EOF

if [ "${monitoring_ok}" = true ]; then
  cat <<EOF
  - Prometheus:  http://localhost:9090
  - Grafana:     http://localhost:3000  (admin/admin -- the Prometheus
                 datasource and the LedgerLake Overview dashboard are
                 provisioned from grafana/, so both are there on first login)
EOF
else
  cat <<EOF

Prometheus/Grafana did NOT start. That is not fatal and nothing above
depends on them -- the database is migrated and both binaries will run.
Most often this is a Docker Hub image pull failing. Retry just that part
with:
    docker compose up -d prometheus grafana
EOF
fi

cat <<EOF

This script only started infrastructure. The Go binaries run on the host,
not in a container, for local dev -- the Dockerfile at the repo root exists
only for deploy/k3s/. To actually run something:

  Run the test suite. Tests truncate tables, so they use their own database
  and refuse any name not ending in _test. Create it once, then migrate it:
    docker exec ${PG_CONTAINER} createdb -U ledger ledger_test
    export TEST_DATABASE_URL="postgres://ledger:ledger@localhost:5432/ledger_test?sslmode=disable"
    DATABASE_URL="\$TEST_DATABASE_URL" ./scripts/migrate.sh
    go test -p 1 ./...

  Start the API (needs only DATABASE_URL, already in .env):
    set -a; source .env; set +a
    go run ./cmd/api

  Start the indexer (also needs BASE_WS_URL / BASE_HTTP_URL -- fill those
  into .env first if you have not already):
    set -a; source .env; set +a
    go run ./cmd/indexer

EOF
