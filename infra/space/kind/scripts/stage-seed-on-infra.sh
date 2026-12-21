#!/usr/bin/env bash
# stage-seed-on-infra.sh — atomically copy host-built seed artifacts
# (rootfs.ext4, metadata.json, manifest.json) into /var/lib/space-seed on the
# Kind infra node(s) so the prebuilt hermetic space-seed-publish OCI image can
# mount them read-only without rebuilding a 1.5 GiB Docker image layer.
set -euo pipefail

KIND_CLUSTER="${KIND_CLUSTER:-space-local}"
SEED_DIR="${SPACE_SEED_OUTPUT_DIR:-${HOME}/.space-devbox/kind/seed/build}"
DEST_DIR="${SPACE_SEED_INFRA_HOST_PATH:-/var/lib/space-seed}"
GENERATION_FILE="${SPACE_SEED_GENERATION_FILE:-}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [[ "${1:-}" != "--under-lock" ]]; then
  exec env SPACE_SEED_OUTPUT_DIR="${SEED_DIR}" \
    KIND_CLUSTER="${KIND_CLUSTER}" \
    SPACE_SEED_INFRA_HOST_PATH="${DEST_DIR}" \
    SPACE_SEED_GENERATION_FILE="${GENERATION_FILE}" \
    bash "${SCRIPT_DIR}/build-seed.sh" --read-lock -- \
    bash "${SCRIPT_DIR}/stage-seed-on-infra.sh" --under-lock
fi

# The shared build lock protects the source, not the destination. Serialize
# staging from the prewarm and image builds through the generation check,
# directory replacement and tag-salt update, so the second copy can skip.
exec 8>>"${SEED_DIR}/.stage.lock"
flock -x 8

for f in rootfs.ext4 metadata.json manifest.json; do
  if [[ ! -f "${SEED_DIR}/${f}" ]]; then
    echo "stage-seed-on-infra.sh: missing ${SEED_DIR}/${f}" >&2
    exit 1
  fi
done

# manifest.json carries the sha256 content_hash of rootfs.ext4, so hashing
# manifest.json + metadata.json uniquely identifies the staged seed generation
# without re-reading the ~1.5 GiB rootfs image.
generation="$(sha256sum "${SEED_DIR}/manifest.json" "${SEED_DIR}/metadata.json" | sha256sum | awk '{print $1}')"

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
  if docker exec "${node}" sh -ec \
    'test -f "$1/rootfs.ext4" && test -f "$1/metadata.json" && test -f "$1/manifest.json" && test "$(cat "$1/.staged-generation" 2>/dev/null || true)" = "$2"' \
    -- "${DEST_DIR}" "${generation}"; then
    continue
  fi
  tar -C "${SEED_DIR}" -cf - rootfs.ext4 metadata.json manifest.json \
    | docker exec -i "${node}" sh -ec \
      'rm -rf "$1" && mkdir -p "$1" && tar -C "$1" -xf - && printf "%s\n" "$3" > "$1/.staged-generation" && chmod 0755 "$1" && chmod 0644 "$1"/* "$1/.staged-generation" && rm -rf "$2" && mv "$1" "$2"' \
      -- "${tmp_dir}" "${DEST_DIR}" "${generation}"
done

if [[ -n "${GENERATION_FILE}" ]]; then
  mkdir -p "$(dirname "${GENERATION_FILE}")"
  gen_tmp="${GENERATION_FILE}.tmp.$$"
  printf '%s\n' "${generation}" > "${gen_tmp}"
  mv "${gen_tmp}" "${GENERATION_FILE}"
fi
