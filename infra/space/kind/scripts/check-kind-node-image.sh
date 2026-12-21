#!/usr/bin/env bash
# check-kind-node-image.sh — refuse a kind cluster whose SPACE nodes do not run
# the SPACE Kind node image this tree builds.
#
# Sandbox workers and builders get their node layer (btrfs /space/cache,
# cgroup subtree, loop devices, device permissions, /space skeleton) from that
# image, baked in at build time the way a production node image bakes it
# (infra/space/kind/node/Dockerfile). Docker fixes a container's image when it
# creates the container, so a cluster created before the image existed, or from
# an older build of it, keeps its node layer for its whole life: the node
# service pods would wait for a btrfs /space/cache that never appears, or run
# on a layer the tree no longer describes. As with a production node image, the
# remedy is to replace the nodes; for kind, that is recreating the cluster.
# Published images carry org.opencontainers.image.version. A local Bazel
# fallback uses manifest-derived references and verified Docker IDs instead.
#
# Does not modify the cluster or Docker images; verifying a Bazel-fallback
# cluster invokes `bazel build` to check tarball diff_ids. Exits 0 when the
# cluster does not exist or every SPACE node runs this tree's image, 1 (with
# the remedy on stderr) otherwise or when the cluster cannot be read.
#
# Usage: check-kind-node-image.sh [cluster] [--fresh]   (default: $SPACE_KIND_CLUSTER or space-local)
set -euo pipefail

KIND_CLUSTER="${1:-${SPACE_KIND_CLUSTER:-space-local}}"
KCTX="kind-$KIND_CLUSTER"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

die() { printf '[check-kind-node-image] ERROR: %s\n' "$*" >&2; exit 1; }

if [[ "${SPACE_KIND_PREBUILT_NODES:-}" == 1 ]]; then
  # Pin every live container to the IDs the fixture verified against the
  # declared tarballs. Never look a tag back up after that verification.
  nodes="$(kind get nodes --name "$KIND_CLUSTER")"
  [[ -n "$nodes" ]] || die "no nodes found in $KIND_CLUSTER"
  for node in $nodes; do
    # On fresh local fallback, kubeadm join can finish before the kubelet
    # registers its Node. Wait for creation, not readiness or pod startup.
    if [[ "${2:-}" == --fresh ]]; then
      kubectl --context "$KCTX" wait --for=create --timeout=30s "node/$node" >/dev/null ||
        die "could not confirm registration of $node in $KCTX within 30s; check kubelet startup"
    fi
    pool="$(kubectl --context "$KCTX" get node "$node" -o 'jsonpath={.metadata.labels.space\.pplx\.net/node-pool}')"
    case "$pool" in
      sandbox|builder) expected="${SPACE_KIND_NODE_IMAGE_ID:?}" ;;
      infra|"") expected="${SPACE_KIND_BASE_NODE_IMAGE_ID:?}" ;;
      *) die "$node has unknown pool $pool" ;;
    esac
    actual="$(docker container inspect "$node" --format '{{.Image}}')"
    [[ "$actual" == "$expected" ]] || die "$node runs $actual, expected $expected; recreate the cluster"
  done
  exit 0
fi

kind get clusters 2>/dev/null | grep -qx "$KIND_CLUSTER" || exit 0

expected_ref="$(bash "$SCRIPT_DIR/kind-node-image.sh" ref)"
expected_tag="${expected_ref##*:}"

# Pool labels are applied by each kubelet as it registers.
nodes=""
for ((attempt = 1; attempt <= 15; attempt++)); do
  nodes="$(kubectl --context "$KCTX" get nodes \
    -l 'space.pplx.net/node-pool in (sandbox,builder)' \
    -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null || true)"
  [[ -z "$nodes" ]] || break
  sleep 2
done
[[ -n "$nodes" ]] || die "no node labelled space.pplx.net/node-pool=sandbox or =builder in $KCTX"

stale=()
for node in $nodes; do
  read -r title tag < <(docker inspect "$node" --format \
    '{{index .Config.Labels "org.opencontainers.image.title"}} {{index .Config.Labels "org.opencontainers.image.version"}}' \
    2>/dev/null || echo "missing missing")
  if [[ "$title" != space-kind-node ]]; then
    stale+=("$node runs $(docker inspect "$node" --format '{{.Config.Image}}' 2>/dev/null || echo 'an unknown image'), not the SPACE Kind node image")
  elif [[ "$tag" != "$expected_tag" ]]; then
    # On restart we no longer have the original loader's environment. Use
    # the container's reference only to select the verifier, not as proof.
    ref="$(docker inspect "$node" --format '{{.Config.Image}}')"
    if [[ "$ref" =~ (^|/)space-kind-node:[0-9a-f]{64}$ ]]; then
      images="$(bash "$SCRIPT_DIR/kind-node-image.sh" bazel-images)" ||
        die "cannot verify the Bazel images for $KIND_CLUSTER; check the build or recreate the cluster"
      read -r _ _ SPACE_KIND_NODE_IMAGE_ID _ SPACE_KIND_BASE_NODE_IMAGE_ID <<<"$images"
      export SPACE_KIND_PREBUILT_NODES=1 SPACE_KIND_NODE_IMAGE_ID SPACE_KIND_BASE_NODE_IMAGE_ID
      exec bash "$SCRIPT_DIR/check-kind-node-image.sh" "$KIND_CLUSTER"
    fi
    stale+=("$node runs SPACE Kind node image $tag; this tree builds $expected_tag")
  fi
done

if (( ${#stale[@]} > 0 )); then
  {
    printf '[check-kind-node-image] ERROR: kind cluster %s has SPACE nodes from another node image:\n' "$KIND_CLUSTER"
    printf '       %s\n' "${stale[@]}"
    printf '       A node gets its node layer (btrfs /space/cache, cgroup subtree, loop\n'
    printf '       devices, /space skeleton) from its image, fixed when kind creates it,\n'
    printf '       just as a production node gets it from its node image. Recreate the\n'
    printf '       cluster to roll the nodes onto %s:\n' "$expected_ref"
    printf '           kind delete cluster --name %s\n' "$KIND_CLUSTER"
    printf '       then re-run the bring-up. The delete keeps the containerd image caches\n'
    printf '       on disk, so the rebuild does not re-pull. See "The node layer" in\n'
    printf '       infra/space/kind/README.md.\n'
  } >&2
  exit 1
fi
printf '[check-kind-node-image] %s: SPACE nodes run %s\n' "$KIND_CLUSTER" "$expected_ref"
