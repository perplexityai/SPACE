#!/usr/bin/env bash
# stage-seed-on-infra.sh — atomically copy host-built seed artifacts
# (rootfs.ext4, metadata.json, manifest.json) into /var/lib/space-seed on the
# Kind infra node(s) so the prebuilt hermetic space-seed-publish OCI image can
# mount them read-only without rebuilding a 1.5 GiB Docker image layer.
set -euo pipefail

KIND_CLUSTER="${KIND_CLUSTER:-space-local}"
SEED_DIR="${SPACE_SEED_OUTPUT_DIR:-${HOME}/.space-devbox/kind/seed/build}"
DEST_DIR="${SPACE_SEED_INFRA_HOST_PATH:-/var/lib/space-seed}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [[ "${1:-}" != "--under-lock" ]]; then
  exec env SPACE_SEED_OUTPUT_DIR="${SEED_DIR}" \
    KIND_CLUSTER="${KIND_CLUSTER}" \
    SPACE_SEED_INFRA_HOST_PATH="${DEST_DIR}" \
    bash "${SCRIPT_DIR}/build-seed.sh" --read-lock -- \
    bash "${SCRIPT_DIR}/stage-seed-on-infra.sh" --under-lock
fi

for f in rootfs.ext4 metadata.json manifest.json; do
  if [[ ! -f "${SEED_DIR}/${f}" ]]; then
    echo "stage-seed-on-infra.sh: missing ${SEED_DIR}/${f}" >&2
    exit 1
  fi
done

nodes=()
while IFS= read -r node; do
  [[ -n "${node}" ]] && nodes+=("${node}")
done < <(
  kubectl --context "kind-${KIND_CLUSTER}" get nodes \
    -l 'space.pplx.net/infra=true' \
    -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'
)

if [[ "${#nodes[@]}" -eq 0 ]]; then
  echo "stage-seed-on-infra.sh: no Kind nodes found with label space.pplx.net/infra=true in kind-${KIND_CLUSTER}" >&2
  exit 1
fi

tmp_dir="${DEST_DIR}.tmp.$$"
for node in "${nodes[@]}"; do
  tar -C "${SEED_DIR}" -cf - rootfs.ext4 metadata.json manifest.json \
    | docker exec -i "${node}" sh -ec \
      'rm -rf "$1" && mkdir -p "$1" && tar -C "$1" -xf - && chmod 0755 "$1" && chmod 0644 "$1"/* && rm -rf "$2" && mv "$1" "$2"' \
      -- "${tmp_dir}" "${DEST_DIR}"
done
