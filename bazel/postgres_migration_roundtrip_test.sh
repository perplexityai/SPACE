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
    echo "postgres_migration_roundtrip_test.sh: failed to resolve runfile: ${path}" >&2
    exit 1
  fi
  printf '%s\n' "${resolved}"
}

if [[ $# -ne 2 ]]; then
  echo "usage: postgres_migration_roundtrip_test.sh MIGRATE_SCRIPT MIGRATOR_BIN" >&2
  exit 2
fi

migrate_script="$(resolve_runfile "$1")"
migrator_bin="$(resolve_runfile "$2")"

pg_label="//bazel/itest:bare_postgres"
pg_port="$(printf '%s\n' "${ASSIGNED_PORTS:-}" | sed -nE "s|.*\"[^\"]*${pg_label}\":\"?([0-9]+)\"?.*|\1|p")"
if [[ -z "${pg_port}" ]]; then
  echo "postgres_migration_roundtrip_test.sh: port for ${pg_label} not found in ASSIGNED_PORTS=${ASSIGNED_PORTS:-<unset>}" >&2
  exit 1
fi

export POSTGRES_CONNECTION_STRING="postgres://postgres@127.0.0.1:${pg_port}/postgres?sslmode=disable"
export SPACE_DB_MIGRATOR_BIN="${migrator_bin}"

bash "${migrate_script}" up
bash "${migrate_script}" status
bash "${migrate_script}" down
bash "${migrate_script}" up
