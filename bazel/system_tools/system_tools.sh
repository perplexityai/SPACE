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
  local rloc="$1"
  local resolved
  resolved="$(rlocation "${rloc}")"
  if [[ -z "${resolved}" || ! -e "${resolved}" ]]; then
    echo "system_tools.sh: failed to resolve runfile: ${rloc}" >&2
    exit 1
  fi
  printf '%s\n' "${resolved}"
}

if [[ -n "${SPACE_BAZEL_SYSTEM_TOOLS_RLOCATIONS:-}" ]]; then
  resolved=""
  read -r -a tool_rlocs <<<"${SPACE_BAZEL_SYSTEM_TOOLS_RLOCATIONS}"
  for rloc in "${tool_rlocs[@]}"; do
    [[ -n "${rloc}" ]] || continue
    tool_path="$(resolve_runfile "${rloc}")"
    tool_dir="${tool_path%/*}"
    case ":${resolved}:" in
      *":${tool_dir}:"*) ;;
      *) resolved="${resolved:+${resolved}:}${tool_dir}" ;;
    esac
  done
  export PATH="${resolved:+${resolved}:}${PATH}"
  unset SPACE_BAZEL_SYSTEM_TOOLS_RLOCATIONS
fi
unset SPACE_BAZEL_SYSTEM_TOOLS_PATH

script_rloc="$1"
shift
script_path="$(resolve_runfile "${script_rloc}")"
if [[ -n "${SPACE_BAZEL_EXACT_RUST_TEST:-}" ]]; then
  # libtest otherwise exits successfully when a renamed case no longer matches.
  selected="$("${script_path}" "$@" --list --format terse)"
  if [[ "${selected%%$'\n'*}" != "${SPACE_BAZEL_EXACT_RUST_TEST}: test" ]]; then
    echo "Expected exactly ${SPACE_BAZEL_EXACT_RUST_TEST}, got: ${selected}" >&2
    exit 1
  fi
  exact_case="${SPACE_BAZEL_EXACT_RUST_TEST}"
  unset SPACE_BAZEL_EXACT_RUST_TEST
fi
# Rust path_tools tests opt in: Bazel passes --test_filter only as
# TESTBRIDGE_TEST_ONLY, which libtest takes as a positional filter.
if [[ -n "${SPACE_BAZEL_FORWARD_TEST_FILTER:-}" && -n "${TESTBRIDGE_TEST_ONLY:-}" ]]; then
  # libtest unions positive filters, so an exact case is filtered here instead.
  if [[ -n "${exact_case:-}" && "${exact_case}" != *"${TESTBRIDGE_TEST_ONLY}"* ]]; then
    echo "system_tools.sh: no case matches ${TESTBRIDGE_TEST_ONLY}; ${exact_case} skipped" >&2
    exit 0
  elif [[ -z "${exact_case:-}" ]]; then
    set -- "$@" "${TESTBRIDGE_TEST_ONLY}"
  fi
fi
unset SPACE_BAZEL_FORWARD_TEST_FILTER
exec "${script_path}" "$@"
