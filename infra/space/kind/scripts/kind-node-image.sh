#!/usr/bin/env bash
# Provide the Kind node image for SPACE sandbox workers and builders
# (infra/space/kind/node/Dockerfile) without rebuilding it on every bring-up.
#
# The immutable publication tag is a checkout key, not a manifest digest.
# Hash the Docker context and Bazel build inputs (paths and contents), then
# the format salt. Local Bazel tarballs use separate manifest-derived tags.
#
#   ref      print the image reference for the current tree
#   base     print the pinned kindest/node base (the Dockerfile's FROM)
#   cluster-base
#            print the kindest/node the cluster config names for the nodes
#            that do not run the SPACE image: the base, or, when
#            SPACE_CI_IMAGE_MIRROR is set and the mirror holds a verified copy,
#            the base's tag pinned to that copy's digest, which `ensure`
#            pulls (see cluster_base_ref)
#   inputs   print the files the tag covers, one per line
#   ensure   make the reference available locally: use a local image with that
#            tag, else pull it from GHCR, else build it. Main CI publishes each
#            new tag, so a registry miss (a tag main has not published yet, or
#            no access) costs a local build, never a failed bring-up. When
#            SPACE_CI_IMAGE_MIRROR is set, also take cluster-base from the
#            mirror, or else from its source, so `kind create` does not pull it
#            from Docker Hub; if both fail, `kind create` pulls it as before.
#   ensure --bootstrap
#            local Linux amd64 bring-up with the Bazel builder can use the pair:
#            on a miss print "bazel <node-ref> <node-id> <base-ref> <base-id>"
#   bazel-images  verify that pair without loading or retagging either image
#   build    build the reference locally, whatever is present
#   publish  push the reference to GHCR unless it is already there (main CI)
#
# For pulls, GHCR_TOKEN logs in to the registry when set. The login and manifest
# reads end after SPACE_REGISTRY_READ_TIMEOUT_SECONDS (default 60), the pull
# after SPACE_DOCKER_PULL_TIMEOUT_SECONDS (default 300), so a stalled registry
# costs a local build rather than the job.
# SPACE_KIND_NODE_IMAGE_REPOSITORY overrides the repository. Builds take the
# base from the repository's third-party image mirror when SPACE_CI_IMAGE_MIRROR
# is set and the mirror has it (ci/mirrored-images.txt);
# otherwise from the Dockerfile's own FROM.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../../.." && pwd)"
MIRROR_IMAGES="${REPO_ROOT}/ci/scripts/mirror-images.sh"
REPOSITORY="${SPACE_KIND_NODE_IMAGE_REPOSITORY:-ghcr.io/perplexityai/space-kind-node}"
SOURCE_URL="https://github.com/perplexityai/SPACE"
DOCKERFILE=infra/space/kind/node/Dockerfile
# Everything the Dockerfile copies, and the Dockerfile itself. A new COPY has to
# be listed here, or the tag would not change when that file does; the build
# context is staged from this list, so an unlisted file fails the build instead
# of silently reaching the image.
INPUTS=(
  "${DOCKERFILE}"
  infra/space/kind/node/space-kind-node.sh
  infra/space/kind/node/containerd/space-runtime.toml
  infra/space/kind/node/kubelet/50-space.conf
  infra/space/kind/node/systemd/space-cache.service
  infra/space/kind/node/systemd/space-cgroup.service
  infra/space/kind/node/systemd/space-kind-devices.service
  infra/space/kind/node/systemd/space-kind-vsock-jails.service
  infra/space/kind/node/systemd/space-layout.service
  infra/space/kind/node/systemd/space-loop-nodes.service
  infra/space/identity/node-identities.sh
  scripts/lib/space-loop-devices.sh
)
# These affect the Bazel image but must not enter the Docker build context.
# Keep this order in sync with bazel/kind_node/BUILD.bazel.
KEY_ONLY_INPUTS=(
  MODULE.bazel
  bazel/kind_node/BUILD.bazel
  bazel/kind_node/configure.py
  bazel/kind_node/publish_metadata.py
  bazel/worker/BUILD.bazel
  bazel/worker/btrfs_progs.BUILD.bazel
  bazel/worker/util_linux.BUILD.bazel
)
# Historical format salt. Keep in sync with bazel/kind_node/publish_metadata.py.
PUBLISH_FORMAT="zstd"

log() { printf '[kind-node-image] %s\n' "$*" >&2; }

sha256() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$@"
  else
    shasum -a 256 "$@"
  fi
}

image_tag() {
  (
    cd "${REPO_ROOT}" || exit 1
    sha256 "${INPUTS[@]}" "${KEY_ONLY_INPUTS[@]}" && echo "format: ${PUBLISH_FORMAT}"
  ) | sha256 | cut -c1-16
}

image_ref() {
  local tag
  tag="$(image_tag)" || return 1
  printf '%s:%s\n' "${REPOSITORY}" "${tag}"
}

base_ref() {
  awk 'toupper($1) == "FROM" { print $2; exit }' "${REPO_ROOT}/${DOCKERFILE}"
}

# `kind create` pulls a node image only when the reference the config gives it
# does not resolve locally. The Dockerfile pins the multi-platform index, and
# the mirror holds that index's linux/amd64 manifest, so the copy `ensure`
# pulls from the mirror resolves under the manifest's digest and not the
# index's. The config names that digest only while the mirror's record of the
# pairing names it (`mirror-images.sh verified`, one bounded read): only then
# does `ensure` take it from the mirror. Otherwise, as outside GitHub CI, the
# config keeps the index, which `ensure` falls back to and kind pulls for the
# host's platform; a listed digest the index does not vouch for is never run.
# Only the containerd image store resolves the tag and digest to a copy pulled
# from another repository, and Kind CI enables it; on the classic store
# `kind create` pulls the manifest from the source.
cluster_base_ref() {
  local base pinned
  base="$(base_ref)"
  # Captured, so a list that fails after printing cannot add a second line.
  if [[ -n "${SPACE_CI_IMAGE_MIRROR:-}" ]] && pinned="$(bash "${MIRROR_IMAGES}" pinned "${base}")" &&
    bash "${MIRROR_IMAGES}" verified "${base}"; then
    printf '%s\n' "${pinned}"
    return 0
  fi
  printf '%s\n' "${base}"
}

# Never fails: whatever this leaves missing, `kind create` pulls itself.
ensure_cluster_base() {
  local ref
  [[ -n "${SPACE_CI_IMAGE_MIRROR:-}" ]] || return 0
  ref="$(cluster_base_ref)"
  if docker image inspect "${ref}" >/dev/null 2>&1; then
    log "using the local ${ref}"
    return 0
  fi
  bash "${MIRROR_IMAGES}" pull "$(base_ref)" >&2 || true
  if ! docker image inspect "${ref}" >/dev/null 2>&1; then
    log "WARNING: ${ref} is not local; kind create pulls it from its source" \
      "(on the classic image store a copy from the mirror does not resolve under that name)"
  fi
}

# A registry command bounded by the CI helpers' deadline. Sourced on first use,
# so `ref` and `inputs` need nothing but this script and the image's inputs.
with_deadline() {
  if ! declare -F space_with_deadline >/dev/null; then
    # shellcheck source=../../../../ci/scripts/lib/test-deps.sh
    source "${REPO_ROOT}/ci/scripts/lib/test-deps.sh"
  fi
  space_with_deadline "$@"
}

registry_login() {
  [ -n "${GHCR_TOKEN:-}" ] || return 0
  printf '%s' "${GHCR_TOKEN}" |
    with_deadline "${SPACE_REGISTRY_READ_TIMEOUT_SECONDS:-60}" docker login "${REPOSITORY%%/*}" --username "${GITHUB_ACTOR:-space-ci}" \
      --password-stdin >/dev/null
}

# Stage the Dockerfile and its COPY sources only, at their repository paths.
stage_context() {
  local dir="$1" input
  for input in "${INPUTS[@]}"; do
    install -D -m 0644 "${REPO_ROOT}/${input}" "${dir}/${input}"
  done
}

# The --build-context options that take the Dockerfile's base from the mirror.
mirrored_base() {
  bash "${MIRROR_IMAGES}" build-contexts "${REPO_ROOT}/${DOCKERFILE}"
}

build_local() {
  local ref context status=0
  ref="$(image_ref)"
  context="$(mktemp -d)"
  stage_context "${context}"
  log "building ${ref}"
  # shellcheck disable=SC2046 # one option per line, none containing spaces
  docker build --provenance=false --sbom=false --file "${context}/${DOCKERFILE}" --tag "${ref}" \
    --build-arg "SPACE_KIND_NODE_IMAGE_TAG=${ref##*:}" \
    --label "org.opencontainers.image.source=${SOURCE_URL}" \
    $(mirrored_base) "${context}" >&2 || status=$?
  rm -rf "${context}"
  return "${status}"
}

# Keep the published tag and the two Bazel manifest-derived tags separate.
# In particular, do not tag a Bazel build as a hit for the Dockerfile inputs.
bazel_images() (
  cd "$REPO_ROOT"
  unset GHCR_TOKEN
  if [[ "${1:-}" == load ]]; then
    # shellcheck source=../../../../bazel/systemtest/load-kind-nodes.sh
    source bazel/systemtest/load-kind-nodes.sh --config=kind-test-hooks >&2
  else
    # shellcheck source=../../../../bazel/systemtest/load-kind-nodes.sh
    source bazel/systemtest/load-kind-nodes.sh --no-load --config=kind-test-hooks >&2
  fi

  # Docker's classic and containerd stores need not use the same ID scheme.
  # As in the systemtest plugin, compare layers by immutable ID, not by tag.
  python3 - <<'PY'
import json
import os
import subprocess
import tarfile
from pathlib import Path

bazel_bin = Path(os.environ["SPACE_KIND_BAZEL_BIN"])


def inspect(ref, template):
    return subprocess.check_output(
        ["docker", "image", "inspect", "--format", template, ref], text=True
    ).strip()


def verified(name, archive):
    ref = (bazel_bin / "bazel/kind_node" / f"{name}.tag.txt").read_text().strip()
    with tarfile.open(bazel_bin / "docker" / archive / "tarball.tar") as tar:
        files = {m.name.removeprefix("./").lstrip("/"): m for m in tar if m.isfile()}
        (manifest,) = json.load(tar.extractfile(files["manifest.json"]))
        if manifest["RepoTags"] != [ref]:
            raise SystemExit(f"{archive} does not declare {ref}")
        config = json.load(
            tar.extractfile(files[manifest["Config"].removeprefix("./").lstrip("/")])
        )
    image_id = inspect(ref, "{{.Id}}")
    layers = json.loads(inspect(image_id, "{{json .RootFS.Layers}}"))
    if not layers or layers != config["rootfs"]["diff_ids"]:
        raise SystemExit(f"{ref}: unexpected Docker layers; recreate the cluster")
    return ref, image_id


print("bazel", *verified("node", "kind_node_load"), *verified("base", "kind_node_base_load"))
PY
)

ensure() {
  local ref error status=0
  ensure_cluster_base
  ref="$(image_ref)"
  if docker image inspect "${ref}" >/dev/null 2>&1; then
    log "using the local ${ref}"
  else
    if ! registry_login; then
      log "WARNING: could not log in to ${REPOSITORY%%/*}; the pull below may fail"
    fi
    error="$(with_deadline "${SPACE_DOCKER_PULL_TIMEOUT_SECONDS:-300}" \
      docker pull --quiet "${ref}" 2>&1 >/dev/null)" || status=$?
    if [[ "${status}" -eq 0 ]]; then
      log "pulled the published ${ref}"
    else
      # 124 and 137: the deadline ended the pull (space_deadline_expired).
      [[ "${status}" -ne 124 && "${status}" -ne 137 ]] \
        || error="no answer within ${SPACE_DOCKER_PULL_TIMEOUT_SECONDS:-300} s"
      log "${ref} is not published or not reachable: ${error%%$'\n'*}"
      # Only bootstrap can re-render both references. Honor the builder
      # selected by up.sh before requiring Bazel on a cold checkout.
      if [[ "${1:-}" == --bootstrap && -z "${GITHUB_ACTIONS:-}" &&
            -z "${SPACE_KIND_NODE_IMAGE:-}${SPACE_KIND_BASE_NODE_IMAGE:-}" &&
            -z "${SPACE_KIND_NODE_IMAGE_REPOSITORY:-}" && "$(uname -sm)" == "Linux x86_64" ]]; then
        local builder
        builder="$(bash "$SCRIPT_DIR/../lib/rust-build.sh" --image-builder)" || return 1
        if [[ "$builder" == bazel ]]; then
          bazel_images load
          return
        fi
      fi
      build_local
    fi
  fi
  printf '%s\n' "${ref}"
}

publish() {
  # Direct main-CI invocation prepares the same launcher as the workflow.
  if [[ $# == 0 ]]; then
    (
      cd "${REPO_ROOT}"
      local push
      push="$(mktemp "${RUNNER_TEMP:?}/kind-node-push.XXXXXX")"
      trap 'rm -f "$push"' EXIT
      env -u GHCR_TOKEN bazel run --output_groups=-clippy_checks,-rustfmt_checks \
        --script_path="$push" //bazel/kind_node:push
      bazel run --output_groups=-clippy_checks,-rustfmt_checks \
        //ci/scripts:infra_images -- publish-node "$push"
    )
    return
  fi
  local ref
  ref="$(image_ref)"
  if with_deadline "${SPACE_REGISTRY_READ_TIMEOUT_SECONDS:-60}" "${CRANE:?}" digest "${ref}" >/dev/null 2>&1; then
    echo "${ref} is already published"
    return 0
  fi
  "$1" --repository "${REPOSITORY}"
  with_deadline "${SPACE_REGISTRY_READ_TIMEOUT_SECONDS:-60}" "$CRANE" digest "${ref}"
}

case "${1:-}" in
  ref) image_ref ;;
  base) base_ref ;;
  cluster-base) cluster_base_ref ;;
  inputs) printf '%s\n' "${INPUTS[@]}" "${KEY_ONLY_INPUTS[@]}" ;;
  ensure) ensure "${2:-}" ;;
  bazel-images) bazel_images ;;
  build) build_local && image_ref ;;
  publish) shift; publish "$@" ;;
  *)
    echo "usage: $0 ref|base|cluster-base|inputs|ensure [--bootstrap]|bazel-images|build|publish" >&2
    exit 2
    ;;
esac
