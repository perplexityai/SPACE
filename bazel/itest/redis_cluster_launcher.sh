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

# Runs a one-node cluster-mode redis-server that owns every slot, for tests
# that need a cluster client (`SPACE_TEST_REDIS_CLUSTER_URL`). The healthcheck
# assigns the slots once the server is up.

resolve_runfile() {
  local path="$1"
  if [[ -e "${path}" ]]; then
    printf '%s\n' "${path}"
    return 0
  fi
  local resolved
  resolved="$(rlocation "${path}")"
  if [[ -z "${resolved}" || ! -e "${resolved}" ]]; then
    echo "redis_cluster_launcher.sh: failed to resolve runfile: ${path}" >&2
    exit 1
  fi
  printf '%s\n' "${resolved}"
}

port=""
bus_port=""
server=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --port)
      port="$2"
      shift 2
      ;;
    --bus-port)
      bus_port="$2"
      shift 2
      ;;
    --redis-server)
      server="$2"
      shift 2
      ;;
    *)
      echo "redis_cluster_launcher.sh: unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

if [[ -z "${port}" || -z "${bus_port}" || -z "${server}" ]]; then
  echo "usage: redis_cluster_launcher.sh --port PORT --bus-port PORT --redis-server PATH" >&2
  exit 2
fi

server="$(resolve_runfile "${server}")"
# The cluster writes its node table to a file; keep it out of the runfiles.
data_dir="$(mktemp -d "${TEST_TMPDIR:-${TMPDIR:-/tmp}}/redis-cluster.XXXXXX")"

# A one-node cluster has met no peer, so it learns no address of its own:
# announce the loopback address it binds so a cluster client's slot map
# points back here.
exec "${server}" \
  --bind 127.0.0.1 \
  --port "${port}" \
  --dir "${data_dir}" \
  --cluster-enabled yes \
  --cluster-port "${bus_port}" \
  --cluster-config-file nodes.conf \
  --cluster-announce-ip 127.0.0.1 \
  --save "" \
  --appendonly no
