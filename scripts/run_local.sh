#!/usr/bin/env bash
#
# Brings up local development infrastructure (Postgres, Prometheus,
# Grafana) and applies migrations, so a fresh clone gets from "just cloned"
# to "database ready" in one command. It does NOT start the indexer or the
# API -- for local dev both binaries run on the host by design (see
# docker-compose.yml's top comment), not from the Dockerfile at the repo
# root (that exists only for deploy/k3s/, see that directory's README).
# This script tells you exactly what to run for those at the end, rather
# than implying `docker compose up` does it, which it does not.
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
# the end.
set -a
# shellcheck disable=SC1091
source .env
set +a

: "${DATABASE_URL:?DATABASE_URL missing from .env -- .env.example should have set it; did something delete the line?}"

# --- bring up infrastructure ---------------------------------------------
#
# Only the three supporting services -- never the Go binaries, which this
# project deliberately runs on the host, not in containers.
#
# postgres gets special handling here that prometheus/grafana don't need:
# docker-compose.yml pins the postgres service to container_name
# ledgerlake-postgres, which is *also* the name of this project's real,
# already-existing dev database on any machine that's run this project
# before -- the one every test in this repo talks to, holding real data.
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
  echo "Starting prometheus and grafana (docker compose up -d)..."
  docker compose up -d prometheus grafana
elif docker ps -a --format '{{.Names}}' | grep -qx "${PG_CONTAINER}"; then
  echo "Found ${PG_CONTAINER} (stopped) -- starting it directly so it keeps its"
  echo "existing data volume, instead of letting compose create a new container"
  echo "under the same name."
  docker start "${PG_CONTAINER}" >/dev/null
  echo "Starting prometheus and grafana (docker compose up -d)..."
  docker compose up -d prometheus grafana
else
  echo "No ${PG_CONTAINER} container found -- first run on this machine."
  echo "Starting postgres, prometheus, and grafana (docker compose up -d)..."
  docker compose up -d postgres prometheus grafana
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
./scripts/migrate.sh

# --- summary ---------------------------------------------------------
#
# Every line below is something an operator can actually copy-paste and
# run; nothing here implies `docker compose up` starts the application,
# because it does not -- see this file's top comment.
cat <<EOF

Ready.

Infrastructure is up and the database is migrated:
  - Postgres:    localhost:5432  (from .env: ${DATABASE_URL})
  - Prometheus:  http://localhost:9090
  - Grafana:     http://localhost:3000  (admin/admin -- no datasource or
                 dashboard is provisioned yet; that is Task 17's job)

This script only started infrastructure. The Go binaries run on the host,
not in a container, for local dev -- the Dockerfile at the repo root exists
only for deploy/k3s/. To actually run something:

  Run the test suite:
    export TEST_DATABASE_URL="${DATABASE_URL}"
    go test -p 1 ./...

  Start the API (needs only DATABASE_URL, already in .env):
    set -a; source .env; set +a
    go run ./cmd/api

  Start the indexer (also needs BASE_WS_URL / BASE_HTTP_URL -- fill those
  into .env first if you have not already):
    set -a; source .env; set +a
    go run ./cmd/indexer

EOF
