#!/usr/bin/env bash
# --- begin runfiles.bash initialization v3 ---
set -uo pipefail; set +e; f=bazel_tools/tools/bash/runfiles/runfiles.bash
# shellcheck disable=SC1090
source "${RUNFILES_DIR:-/dev/null}/$f" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "${RUNFILES_MANIFEST_FILE:-/dev/null}" | cut -f2- -d' ')" 2>/dev/null || \
  source "$0.runfiles/$f" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "$0.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "$0.exe.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \
  { echo>&2 "ERROR: cannot find $f"; exit 1; }; f=; set -e
# --- end runfiles.bash initialization v3 ---

resolve_runfile() {
  local path="$1"
  if [[ -e "${path}" ]]; then
    printf '%s\n' "${path}"
    return 0
  fi
  local resolved
  resolved="$(rlocation "${path}")"
  if [[ -z "${resolved}" || ! -e "${resolved}" ]]; then
    echo "postgres_launcher.sh: failed to resolve runfile: ${path}" >&2
    exit 1
  fi
  printf '%s\n' "${resolved}"
}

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

initdb="$(resolve_runfile "${initdb}")"
postgres="$(resolve_runfile "${postgres}")"

initdb_abs="$(abs_path "${initdb}")"
postgres_abs="$(abs_path "${postgres}")"
initdb_real="$(readlink -f "${initdb_abs}" 2>/dev/null || printf '%s\n' "${initdb_abs}")"
pg_root_real="$(cd "$(dirname "${initdb_real}")/.." && pwd)"
pg_lib_dir="$(cd "$(dirname "${initdb_abs}")/../lib" && pwd)"

make_traversable() {
  local dir="$1"
  while [[ -n "${dir}" && "${dir}" != "/" ]]; do
    chmod a+rx "${dir}" 2>/dev/null || true
    dir="$(dirname "${dir}")"
  done
}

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
export LD_LIBRARY_PATH="${pg_lib_dir}:${pg_root_real}/lib${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"

if [[ "$(id -u)" -eq 0 ]]; then
  # Ensure `nobody` can traverse both the runfiles symlinks and the underlying
  # Bazel repo cache directory (which can be mode 0700 on local runners) so
  # `initdb`/`postgres` can load bundled `libicuuc.so.72` and `share/` files.
  make_traversable "$(dirname "${initdb_abs}")"
  make_traversable "$(dirname "${initdb_real}")"
  chmod -R a+rX "${pg_root_real}/bin" "${pg_root_real}/lib" "${pg_root_real}/share" 2>/dev/null || true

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
      printf -v quoted '%q ' env "LD_LIBRARY_PATH=${LD_LIBRARY_PATH}" "$@"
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
