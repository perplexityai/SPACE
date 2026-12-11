#!/usr/bin/env bash
set -euo pipefail

readonly INPUT_HASH_FILE="${1:?usage: guest_kernel_smoke.sh INPUT_HASH_FILE [--force-rebuild]}"
shift || true

force_rebuild=false
while [[ $# -gt 0 ]]; do
  case "$1" in
    --force-rebuild)
      force_rebuild=true
      shift
      ;;
    *)
      echo "ERROR: unknown argument: $1" >&2
      echo "usage: guest_kernel_smoke.sh INPUT_HASH_FILE [--force-rebuild]" >&2
      exit 2
      ;;
  esac
done

bazel_hash="$(<"${INPUT_HASH_FILE}")"
if [[ ! "${bazel_hash}" =~ ^[0-9a-f]{16}$ ]]; then
  echo "ERROR: invalid Bazel guest kernel input hash: ${bazel_hash}" >&2
  exit 1
fi

workspace_dir="${BUILD_WORKSPACE_DIRECTORY:-$(pwd)}"
cd "${workspace_dir}"

ci_hash="$(bash templates/firecracker/kernel/ci.sh hash)"
if [[ "${bazel_hash}" != "${ci_hash}" ]]; then
  echo "ERROR: Bazel guest kernel input hash (${bazel_hash}) does not match templates/firecracker/kernel/ci.sh hash (${ci_hash})" >&2
  exit 1
fi
echo "Verified Bazel guest kernel input hash matches ci.sh: ${bazel_hash}"

if [[ "${force_rebuild}" == "true" ]]; then
  output_root="$(mktemp -d)"
  trap 'rm -rf "${output_root}"' EXIT
  env -u ARCH -u KERNEL_VERSION -u FIRECRACKER_CI_VERSION \
    -u KERNEL_SOURCE_COMMIT -u BASE_CONFIG_SHA256 -u CONFIG_FRAGMENT \
    OUTPUT_DIR="${output_root}" bash templates/firecracker/kernel/build.sh
  artifact_dir="$(echo "${output_root}"/vmlinux-*)"
  kernel_version="${artifact_dir##*/vmlinux-}"
  (cd "${artifact_dir}" && sha256sum --check --strict vmlinux.bin.sha256)
  bash templates/firecracker/kernel/smoke-boot.sh "${artifact_dir}/vmlinux.bin" "${kernel_version}"
else
  # Read-only check: skips the ~30-minute rebuild when the public GHCR pass
  # marker already exists for this exact input hash, otherwise builds and
  # QEMU-smokes the kernel without writing to GHCR or needing github.token.
  bash templates/firecracker/kernel/ci.sh check
fi
