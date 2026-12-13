#!/usr/bin/env bash
set -euo pipefail

# --- begin runfiles.bash initialization v3 ---
# Copy-pasted from the Bazel Bash runfiles library v3.
set -uo pipefail; set +e; f=bazel_tools/tools/bash/runfiles/runfiles.bash
# shellcheck disable=SC1090
source "${RUNFILES_DIR:-/dev/null}/$f" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "${RUNFILES_MANIFEST_FILE:-/dev/null}" | cut -f2- -d' ')" 2>/dev/null || \
  source "$0.runfiles/$f" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "$0.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "$0.exe.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \
  { echo>&2 "ERROR: cannot find $f"; exit 1; }; f=; set -e
# --- end runfiles.bash initialization v3 ---

# Keep host PATH out of Bazel's remote cache key (`env_inherit`), while still
# finding standard Linux and macOS/Homebrew Docker/GNU tools when executed.
export PATH="${PATH:-/usr/local/bin:/usr/bin:/bin}:/usr/local/bin:/opt/homebrew/bin"

hash_file="$(rlocation "${INPUT_HASH_RLOCATION:?INPUT_HASH_RLOCATION must be set}")"
if [[ ! -f "${hash_file}" ]]; then
  echo "ERROR: input_hash file not found at ${hash_file}" >&2
  exit 1
fi

bazel_hash="$(tr -d '[:space:]' <"${hash_file}")"
if [[ ! "${bazel_hash}" =~ ^[0-9a-f]{16}$ ]]; then
  echo "ERROR: unexpected Bazel guest kernel input hash: '${bazel_hash}'" >&2
  exit 1
fi

repo_root="${SPACE_REPO_ROOT:-${BUILD_WORKSPACE_DIRECTORY:-}}"
if [[ -z "${repo_root}" || ! -f "${repo_root}/templates/firecracker/kernel/ci.sh" ]]; then
  echo "ERROR: set SPACE_REPO_ROOT to the SPACE repository checkout" >&2
  exit 1
fi

cd "${repo_root}"

ci_hash="$(bash templates/firecracker/kernel/ci.sh hash)"
if [[ "${bazel_hash}" != "${ci_hash}" ]]; then
  echo "ERROR: Bazel input hash (${bazel_hash}) != ci.sh hash (${ci_hash})" >&2
  exit 1
fi

echo "Bazel guest kernel input hash verified: ${bazel_hash}"
# Read-only check: skips the ~30-minute Docker Linux 6.1.155 compile + QEMU TCG
# boot smoke when a public GHCR pass marker already exists for this hash, and
# runs build + QEMU smoke locally without writing to GHCR when it does not.
exec bash templates/firecracker/kernel/ci.sh check
