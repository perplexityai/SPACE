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
if [[ -z "${repo_root}" || ! -f "${repo_root}/templates/firecracker/kernel/build.sh" ]]; then
  echo "ERROR: set SPACE_REPO_ROOT to the SPACE repository checkout" >&2
  exit 1
fi

cd "${repo_root}"

# Prove Bazel's declared //:firecracker_kernel inputs match ci.sh's git input set.
ci_hash="$(bash templates/firecracker/kernel/ci.sh hash)"
if [[ "${bazel_hash}" != "${ci_hash}" ]]; then
  echo "ERROR: Bazel input hash (${bazel_hash}) != ci.sh hash (${ci_hash})" >&2
  exit 1
fi
echo "Bazel guest kernel input hash verified: ${bazel_hash}"

sha256_check() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum --check --strict "$@"
  else
    shasum -a 256 --check --strict "$@"
  fi
}

timeout_bin="$(command -v timeout || command -v gtimeout || true)"
with_deadline() {
  local seconds="$1"
  shift
  if [[ -n "${timeout_bin}" ]]; then
    "${timeout_bin}" --kill-after=10 "${seconds}" "$@"
  else
    "$@"
  fi
}

# Match registry fetch errors from BuildKit/Docker so only mirror transport
# failures fall back to the upstream Dockerfile base (compilation and QEMU
# failures remain fatal).
readonly FETCH_FAILURE='^ERROR:.*(httpReadSeeker|could not fetch content descriptor|failed to copy:|unexpected status|failed to verify|blob unknown|failed to do request|failed to resolve source metadata|i/o timeout|connection reset|connection refused|TLS handshake timeout|unexpected EOF|no such host|context deadline exceeded)'

kernel_dir="${repo_root}/templates/firecracker/kernel"
output_root="$(mktemp -d)"
cleanup() {
  rm -rf "${output_root}"
}
trap cleanup EXIT

# Use the third-party GHCR image mirror when SPACE_CI_IMAGE_MIRROR is set,
# falling back cleanly to the Dockerfile's own base digest if unavailable.
build_options=""
if [[ -n "${SPACE_CI_IMAGE_MIRROR:-}" && -f "${repo_root}/ci/scripts/mirror-images.sh" ]]; then
  if ! build_options="$(with_deadline 120 bash "${repo_root}/ci/scripts/mirror-images.sh" build-contexts "${kernel_dir}/Dockerfile")"; then
    echo "WARNING: image mirror lookup failed or timed out; building from Dockerfile base" >&2
    build_options=""
  fi
fi

# Run a command with mirror build-contexts under a bounded deadline; if it
# fails due to a registry fetch error or times out while using the mirror,
# disable mirror contexts for this and subsequent builds and retry once from
# the Dockerfile source.
run_with_mirror_fallback() {
  local deadline="$1"
  shift
  if [[ -z "${build_options}" ]]; then
    KERNEL_DOCKER_BUILD_OPTIONS="" "$@"
    return $?
  fi

  local log started took status=0 last_error=""
  log="$(mktemp "${output_root}/build-log.XXXXXX")"
  started="${SECONDS}"
  with_deadline "${deadline}" env KERNEL_DOCKER_BUILD_OPTIONS="${build_options}" "$@" > >(tee "${log}") 2>&1 || status=$?
  took="$((SECONDS - started))"
  if [[ "${status}" -eq 0 ]]; then
    rm -f "${log}"
    return 0
  fi

  last_error="$(grep '^ERROR:' "${log}" | tail -n 1 || true)"
  rm -f "${log}"
  local timed_out=false
  if [[ -n "${timeout_bin}" && ( "${status}" -eq 124 || "${status}" -eq 137 ) && "${took}" -ge "$((deadline - 3))" ]]; then
    timed_out=true
  fi
  if [[ "${timed_out}" == "true" || "${last_error}" =~ ${FETCH_FAILURE} ]]; then
    echo "WARNING: mirror fetch failed or timed out; retrying from Dockerfile source without mirror" >&2
    build_options=""
    KERNEL_DOCKER_BUILD_OPTIONS="" "$@"
    return $?
  fi
  return "${status}"
}

# Build the default x86_64 guest kernel profile directly without reading or
# writing any GHCR pass marker or BuildKit registry cache.
run_with_mirror_fallback 3600 \
  env -u ARCH -u KERNEL_VERSION -u FIRECRACKER_CI_VERSION \
  -u KERNEL_SOURCE_COMMIT -u BASE_CONFIG_SHA256 -u CONFIG_FRAGMENT \
  OUTPUT_DIR="${output_root}" \
  bash "${kernel_dir}/build.sh"

artifact_dirs=("${output_root}"/vmlinux-*)
if [[ "${#artifact_dirs[@]}" -ne 1 || ! -d "${artifact_dirs[0]}" ]]; then
  echo "ERROR: expected a single vmlinux-* output directory in ${output_root}" >&2
  exit 1
fi
artifact_dir="${artifact_dirs[0]}"
kernel_version="${artifact_dir##*/vmlinux-}"

if [[ ! -f "${artifact_dir}/vmlinux.bin" || ! -f "${artifact_dir}/config" ]]; then
  echo "ERROR: build did not produce vmlinux.bin and config in ${artifact_dir}" >&2
  exit 1
fi
(cd "${artifact_dir}" && sha256_check vmlinux.bin.sha256)

run_with_mirror_fallback 1800 \
  bash "${kernel_dir}/smoke-boot.sh" "${artifact_dir}/vmlinux.bin" "${kernel_version}"
