#!/usr/bin/env bash
#
# Checks which DATABASE_URL migrate.sh and run_local.sh hand to psql. Runs
# copies of them in a temp dir with a fake .env and a stub docker on PATH, so
# no real container or .env is touched.
#
# Usage: ./scripts/env_precedence_test.sh [script...]
set -euo pipefail
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp="$(mktemp -d)"
trap 'rm -rf "${tmp}"' EXIT

mkdir "${tmp}/bin" "${tmp}/scripts" "${tmp}/migrations"
cp "${repo}/scripts/migrate.sh" "${repo}/scripts/run_local.sh" "${tmp}/scripts/"
touch "${tmp}/migrations/001.up.sql"
echo 'DATABASE_URL=postgres://dotenv/db' > "${tmp}/.env"
cat > "${tmp}/bin/docker" <<'STUB'
#!/usr/bin/env bash
case "$1 $*" in
  ps*) echo ledgerlake-postgres ;;
  *" psql "*) cat >/dev/null; echo "$*" >> "${PSQL_LOG}" ;;
esac
STUB
chmod +x "${tmp}/bin/docker"
export PATH="${tmp}/bin:${PATH}" PSQL_LOG="${tmp}/psql.log"

rc=0
check() { # name, expected DSN, script, [VAR=value...]
  : > "${PSQL_LOG}"
  env -u DATABASE_URL "${@:4}" bash "${tmp}/scripts/$3" >/dev/null
  if grep -q "psql $2 " "${PSQL_LOG}"; then
    echo "ok   $3: $1"
  else
    echo "FAIL $3: $1: psql was run as: $(cat "${PSQL_LOG}")"
    rc=1
  fi
}

scripts=("$@")
[ $# -gt 0 ] || scripts=(migrate.sh run_local.sh)
for s in "${scripts[@]}"; do
  check "caller's DATABASE_URL wins over .env" postgres://caller/db "$s" DATABASE_URL=postgres://caller/db
  check ".env is used when the caller supplies nothing" postgres://dotenv/db "$s"
done
exit "${rc}"
