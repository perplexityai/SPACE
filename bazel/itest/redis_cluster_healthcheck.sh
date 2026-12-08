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

# Ready once the one-node cluster owns every slot and reports `cluster_state:ok`.
# Assigning slots fails once they are assigned, so each probe tries it and
# then checks the state.

resolve_runfile() {
  local path="$1"
  if [[ -e "${path}" ]]; then
    printf '%s\n' "${path}"
    return 0
  fi
  local resolved
  resolved="$(rlocation "${path}")"
  if [[ -z "${resolved}" || ! -e "${resolved}" ]]; then
    echo "redis_cluster_healthcheck.sh: failed to resolve runfile: ${path}" >&2
    exit 1
  fi
  printf '%s\n' "${resolved}"
}

port=""
cli=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --port)
      port="$2"
      shift 2
      ;;
    --redis-cli)
      cli="$2"
      shift 2
      ;;
    *)
      echo "redis_cluster_healthcheck.sh: unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

if [[ -z "${port}" || -z "${cli}" ]]; then
  echo "usage: redis_cluster_healthcheck.sh --port PORT --redis-cli PATH" >&2
  exit 2
fi

cli="$(resolve_runfile "${cli}")"

"${cli}" -h 127.0.0.1 -p "${port}" cluster addslotsrange 0 16383 >/dev/null 2>&1 || true
"${cli}" -h 127.0.0.1 -p "${port}" cluster info 2>/dev/null | grep -q '^cluster_state:ok'
