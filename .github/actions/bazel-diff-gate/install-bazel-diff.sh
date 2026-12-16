#!/usr/bin/env bash
set -euo pipefail

readonly BAZEL_DIFF_VERSION="v83.0.0"
readonly BAZEL_DIFF_ASSET="bazel-diff-rust-linux-amd64"
readonly BAZEL_DIFF_URL="https://github.com/Tinder/bazel-diff/releases/download/${BAZEL_DIFF_VERSION}/${BAZEL_DIFF_ASSET}"
readonly BAZEL_DIFF_SHA256="271a9180644eb1a400faa5032426f8ad01e375874d10df8aa08660f911585314"

dest="${1:-${RUNNER_TEMP:-/tmp}/bazel-diff/${BAZEL_DIFF_ASSET}}"
mkdir -p "$(dirname "${dest}")"

verify_checksum() {
  local file="$1"
  printf '%s  %s\n' "${BAZEL_DIFF_SHA256}" "${file}" | sha256sum -c - >/dev/null 2>&1
}

if [[ -f "${dest}" ]] && verify_checksum "${dest}"; then
  chmod +x "${dest}"
  printf '%s\n' "${dest}"
  exit 0
fi

tmp="${dest}.tmp.$$"
trap 'rm -f "${tmp}"' EXIT

curl -fsSL --retry 3 --retry-delay 2 --connect-timeout 15 --max-time 120 \
  -o "${tmp}" "${BAZEL_DIFF_URL}"

if ! verify_checksum "${tmp}"; then
  echo "::error::SHA-256 checksum mismatch for ${BAZEL_DIFF_URL}" >&2
  exit 1
fi

chmod +x "${tmp}"
mv -f "${tmp}" "${dest}"
printf '%s\n' "${dest}"
