#!/usr/bin/env bash
# --- begin runfiles.bash initialization v3 ---
set -uo pipefail; set +e; f=bazel_tools/tools/bash/runfiles/runfiles.bash
# shellcheck disable=SC1090
source "${RUNFILES_DIR:-/dev/null}/$f" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "${RUNFILES_MANIFEST_FILE:-/dev/null}" | cut -f2- -d' ')" 2>/dev/null || \
  source "$0.runfiles/$f" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "$0.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "$0.exe.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \
  true
f=; set -e
# --- end runfiles.bash initialization v3 ---

resolve_runfile() {
  local path="$1"
  local resolved=""
  if declare -F rlocation >/dev/null 2>&1; then
    resolved="$(rlocation "${path}" || true)"
  fi
  if [[ -n "${resolved}" && -e "${resolved}" ]]; then
    realpath "${resolved}"
    return 0
  fi
  if [[ -e "${path}" ]]; then
    realpath "${path}"
    return 0
  fi
  echo "cargo_env_runner.sh: failed to resolve runfile: ${path}" >&2
  exit 1
}

cargo_rloc="${1:?missing cargo rlocationpath}"
rustc_rloc="${2:?missing rustc rlocationpath}"
shift 2

cargo_bin="$(resolve_runfile "${cargo_rloc}")"
rustc_bin="$(resolve_runfile "${rustc_rloc}")"

cargo_dir="$(dirname "${cargo_bin}")"
rustc_dir="$(dirname "${rustc_bin}")"
export CARGO="${cargo_bin}"
export RUSTC="${rustc_bin}"
export CARGO_HOME="${CARGO_HOME:-${TMPDIR:-/tmp}/bazel-cargo-home}"
mkdir -p "${CARGO_HOME}"
export PATH="${cargo_dir}:${rustc_dir}:${PATH}"

if [[ -n "${BUILD_WORKING_DIRECTORY:-}" ]]; then
  cd "${BUILD_WORKING_DIRECTORY}"
fi

exec "$@"
