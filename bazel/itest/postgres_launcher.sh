#!/usr/bin/env bash
set -euo pipefail

port=""
initdb=""
postgres=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --port)
      port="$2"
      shift 2
      ;;
    --initdb)
      initdb="$2"
      shift 2
      ;;
    --postgres)
      postgres="$2"
      shift 2
      ;;
    *)
      echo "postgres_launcher.sh: unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

if [[ -z "${port}" || -z "${initdb}" || -z "${postgres}" ]]; then
  echo "usage: postgres_launcher.sh --port PORT --initdb PATH --postgres PATH" >&2
  exit 2
fi

abs_path() {
  local target="$1"
  printf '%s/%s\n' "$(cd "$(dirname "${target}")" && pwd)" "$(basename "${target}")"
}

initdb_abs="$(abs_path "${initdb}")"
postgres_abs="$(abs_path "${postgres}")"

# Use TCP-only (`-k ""`) because Bazel sandbox `$TEST_TMPDIR` paths exceed
# Linux's 107-byte Unix-domain `sun_path` limit.
pg_args=(
  -h 127.0.0.1
  -p "${port}"
  -k ""
  -c listen_addresses=127.0.0.1
  -c fsync=off
  -c synchronous_commit=off
  -c full_page_writes=off
  -c max_connections=200
)

export LC_ALL=C

if [[ "$(id -u)" -eq 0 ]]; then
  # PostgreSQL refuses to run as root (UID 0), which occurs in OCI RBE
  # containers and `sudo`-elevated privileged test runs. Allocate the data
  # directory under `/tmp` (mode 1777) so `nobody` can traverse it even when
  # `$TEST_TMPDIR` has 0700 parent directories.
  pg_data="$(mktemp -d /tmp/pg-itest.XXXXXX)"
  pg_group="nogroup"
  if ! getent group "${pg_group}" >/dev/null 2>&1; then
    pg_group="nobody"
  fi
  chown "nobody:${pg_group}" "${pg_data}"
  chmod 0700 "${pg_data}"

  run_as_nobody() {
    if command -v setpriv >/dev/null 2>&1; then
      setpriv --reuid=nobody --regid="${pg_group}" --clear-groups "$@"
    else
      local quoted=""
      printf -v quoted '%q ' "$@"
      su -s /bin/sh nobody -c "${quoted}"
    fi
  }

  cleanup() {
    if [[ -n "${child_pid:-}" ]]; then
      kill -TERM "${child_pid}" 2>/dev/null || true
      wait "${child_pid}" 2>/dev/null || true
    fi
    rm -rf "${pg_data}"
  }
  trap cleanup EXIT INT TERM

  run_as_nobody "${initdb_abs}" \
    -D "${pg_data}" \
    --username=postgres \
    --auth=trust \
    --no-sync \
    --encoding=UTF8 \
    --locale=C >/dev/null

  run_as_nobody "${postgres_abs}" -D "${pg_data}" "${pg_args[@]}" &
  child_pid=$!
  wait "${child_pid}"
  exit $?
fi

pg_data="$(mktemp -d "${TEST_TMPDIR:-/tmp}/pg-itest.XXXXXX")"

"${initdb_abs}" \
  -D "${pg_data}" \
  --username=postgres \
  --auth=trust \
  --no-sync \
  --encoding=UTF8 \
  --locale=C >/dev/null

exec "${postgres_abs}" -D "${pg_data}" "${pg_args[@]}"
