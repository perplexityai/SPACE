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
cluster_name=""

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
    --cluster-name)
      cluster_name="$2"
      shift 2
      ;;
    *)
      echo "postgres_launcher.sh: unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

if [[ -z "${port}" || -z "${initdb}" || -z "${postgres}" ]]; then
  echo "usage: postgres_launcher.sh --port PORT --initdb PATH --postgres PATH [--cluster-name NAME]" >&2
  exit 2
fi

abs_path() {
  local target="$1"
  printf '%s/%s\n' "$(cd "$(dirname "${target}")" && pwd)" "$(basename "${target}")"
}

initdb="$(resolve_runfile "${initdb}")"
postgres="$(resolve_runfile "${postgres}")"

initdb_abs="$(abs_path "${initdb}")"
pg_runfiles_root="$(cd "$(dirname "${initdb_abs}")/.." && pwd)"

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
# A caller that picked the port itself names the server, to tell it from
# another already listening there.
if [[ -n "${cluster_name}" ]]; then
  pg_args+=(-c "cluster_name=${cluster_name}")
fi

# Stage a physical copy of only the filtered PostgreSQL runfiles tree (which
# excludes `GLIBC_2.36` host-incompatible libs via `postgres.BUILD.bazel`) into
# a test-owned directory. This avoids ever pointing `LD_LIBRARY_PATH` at the
# unfiltered external archive and avoids `chmod`ing runfiles or repo-cache
# ancestor directories when dropping privileges to `nobody`.
stage_filtered_postgres() {
  local stage_parent="$1"
  pg_stage="$(mktemp -d "${stage_parent}/pg-itest-runtime.XXXXXX")"
  chmod 0755 "${pg_stage}"
  for subdir in bin lib share; do
    if [[ -d "${pg_runfiles_root}/${subdir}" ]]; then
      cp -RL "${pg_runfiles_root}/${subdir}" "${pg_stage}/${subdir}"
    fi
  done
  chmod -R a+rX "${pg_stage}"
}

export LC_ALL=C

pg_stage=""
pg_data=""
child_pid=""
# Stops the launched server process and waits for it to exit. SIGINT triggers
# PostgreSQL fast shutdown (ending open client sessions); SIGTERM would wait
# for every session to close, and a test can still hold one when dropping its
# fixture. Bound teardown to the launched `child_pid` directly rather than
# reading `postmaster.pid` from the `nobody`-owned data directory. A server
# that has not exited after 10 seconds is killed.
stop_postgres() {
  kill -INT "${child_pid}" 2>/dev/null || return 0
  local waited=0
  while kill -0 "${child_pid}" 2>/dev/null; do
    if [[ "${waited}" -ge 100 ]]; then
      kill -KILL "${child_pid}" 2>/dev/null || true
      break
    fi
    sleep 0.1
    waited=$((waited + 1))
  done
}

cleanup() {
  if [[ -n "${child_pid}" ]]; then
    stop_postgres
    wait "${child_pid}" 2>/dev/null || true
    child_pid=""
  fi
  if [[ -n "${pg_data}" ]]; then
    rm -rf "${pg_data}"
  fi
  if [[ -n "${pg_stage}" ]]; then
    rm -rf "${pg_stage}"
  fi
}
trap cleanup EXIT INT TERM

if [[ "$(id -u)" -eq 0 ]]; then
  # PostgreSQL refuses to run as root (UID 0), which occurs in OCI RBE
  # containers and `sudo`-elevated privileged test runs. Allocate both the
  # staged runtime and data directory under `/tmp` (mode 1777) so `nobody` can
  # traverse them even when `$TEST_TMPDIR` or the Bazel cache has 0700 parents.
  stage_filtered_postgres "/tmp"
  export LD_LIBRARY_PATH="${pg_stage}/lib${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"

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

  run_as_nobody "${pg_stage}/bin/initdb" \
    -D "${pg_data}" \
    --username=postgres \
    --auth=trust \
    --no-sync \
    --encoding=UTF8 \
    --locale=C >/dev/null

  # Launch postgres directly (not via the shell function) so `setpriv` execs
  # the postmaster in place and `child_pid` is the postmaster PID itself.
  if command -v setpriv >/dev/null 2>&1; then
    setpriv --reuid=nobody --regid="${pg_group}" --clear-groups       "${pg_stage}/bin/postgres" -D "${pg_data}" "${pg_args[@]}" &
  else
    quoted=""
    printf -v quoted '%q ' env "LD_LIBRARY_PATH=${LD_LIBRARY_PATH}"       "${pg_stage}/bin/postgres" -D "${pg_data}" "${pg_args[@]}"
    su -s /bin/sh nobody -c "exec ${quoted}" &
  fi
  child_pid=$!
  wait "${child_pid}"
  exit $?
fi

stage_filtered_postgres "${TEST_TMPDIR:-/tmp}"
export LD_LIBRARY_PATH="${pg_stage}/lib${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"
pg_data="$(mktemp -d "${TEST_TMPDIR:-/tmp}/pg-itest.XXXXXX")"

"${pg_stage}/bin/initdb" \
  -D "${pg_data}" \
  --username=postgres \
  --auth=trust \
  --no-sync \
  --encoding=UTF8 \
  --locale=C >/dev/null

"${pg_stage}/bin/postgres" -D "${pg_data}" "${pg_args[@]}" &
child_pid=$!
wait "${child_pid}"
exit $?
