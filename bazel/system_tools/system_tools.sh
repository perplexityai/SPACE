#!/usr/bin/env bash
set -euo pipefail

root="${TEST_SRCDIR}/${TEST_WORKSPACE}"
if [[ -n "${SPACE_BAZEL_SYSTEM_TOOLS_PATH:-}" ]]; then
  resolved=""
  IFS=":" read -r -a dirs <<<"${SPACE_BAZEL_SYSTEM_TOOLS_PATH}"
  for rel in "${dirs[@]}"; do
    [[ -n "${rel}" ]] || continue
    resolved="${resolved:+${resolved}:}${root}/${rel}"
  done
  export PATH="${resolved:+${resolved}:}${PATH}"
  unset SPACE_BAZEL_SYSTEM_TOOLS_PATH
fi

script="$1"
shift
exec "${root}/${script}" "$@"
