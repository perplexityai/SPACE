#!/usr/bin/env bash
# Check Rust source formatting using Bazel's pinned rustfmt toolchain.
# Used for Rust files outside any rust_library/rust_binary target (such as
# cargo-fuzz harness entry points under fuzz/fuzz_targets/).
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
    printf '%s\n' "${resolved}"
    return 0
  fi
  if [[ -e "${path}" ]]; then
    printf '%s\n' "${path}"
    return 0
  fi
  echo "rustfmt_check_test.sh: failed to resolve runfile: ${path}" >&2
  exit 1
}

rustfmt_rloc=""
edition="2024"
src_rlocs=()

while (($# > 0)); do
  case "$1" in
    --rustfmt)
      rustfmt_rloc="${2:?missing value for --rustfmt}"
      shift 2
      ;;
    --edition)
      edition="${2:?missing value for --edition}"
      shift 2
      ;;
    --)
      shift
      src_rlocs+=("$@")
      break
      ;;
    *)
      src_rlocs+=("$1")
      shift
      ;;
  esac
done

if [[ -z "${rustfmt_rloc}" || ${#src_rlocs[@]} -eq 0 ]]; then
  echo "usage: rustfmt_check_test.sh --rustfmt RLOC [--edition EDITION] -- FILE_RLOC..." >&2
  exit 2
fi

rustfmt_bin="$(resolve_runfile "${rustfmt_rloc}")"
files=()
for rloc in "${src_rlocs[@]}"; do
  files+=("$(resolve_runfile "${rloc}")")
done

exec "${rustfmt_bin}" --edition "${edition}" --check "${files[@]}"
