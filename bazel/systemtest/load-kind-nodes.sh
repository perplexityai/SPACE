#!/usr/bin/env bash
# Load the same Docker-save outputs the systemtest fixture verifies against
# its runfiles. Both host images are local before Kind starts.
# Pass `--no-load` to build and resolve `SPACE_KIND_BAZEL_BIN` without running
# `docker load`. Remaining arguments are Bazel build flags (defaults to
# `--config=kind-test-hooks`) so Skyframe reuses its analysis cache.
set -euo pipefail
_kind_nodes_load=1
if [[ "${1:-}" == --no-load ]]; then
    _kind_nodes_load=0
    shift
fi
_kind_nodes_flags=("$@")
if (( ${#_kind_nodes_flags[@]} == 0 )); then
    _kind_nodes_flags=(--config=kind-test-hooks)
fi
_kind_nodes_started=$SECONDS
bazel build "${_kind_nodes_flags[@]}" --remote_download_outputs=toplevel \
    //bazel/kind_node:node_tags //docker:kind_node_tarball //docker:kind_node_base_tarball
_kind_nodes_built=$SECONDS
SPACE_KIND_BAZEL_BIN="$(bazel info "${_kind_nodes_flags[@]}" --remote_download_outputs=toplevel bazel-bin)"
read -r SPACE_KIND_NODE_IMAGE <"${SPACE_KIND_BAZEL_BIN}/bazel/kind_node/node.tag.txt"
read -r SPACE_KIND_BASE_NODE_IMAGE <"${SPACE_KIND_BAZEL_BIN}/bazel/kind_node/base.tag.txt"
export SPACE_KIND_BAZEL_BIN SPACE_KIND_NODE_IMAGE SPACE_KIND_BASE_NODE_IMAGE
if (( _kind_nodes_load == 1 )); then
    docker load -i "${SPACE_KIND_BAZEL_BIN}/docker/kind_node_base_load/tarball.tar"
    docker load -i "${SPACE_KIND_BAZEL_BIN}/docker/kind_node_load/tarball.tar"
    export SPACE_KIND_PREBUILT_NODES=1
    echo "Kind node images: Bazel $((_kind_nodes_built - _kind_nodes_started))s, Docker load $((SECONDS - _kind_nodes_built))s"
else
    echo "Kind node images: Bazel $((_kind_nodes_built - _kind_nodes_started))s (no-load)"
fi
unset _kind_nodes_load _kind_nodes_flags _kind_nodes_started _kind_nodes_built
