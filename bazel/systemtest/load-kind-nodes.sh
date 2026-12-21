#!/usr/bin/env bash
# Load the same Docker-save outputs the systemtest fixture verifies against
# its runfiles. Both host images are local before Kind starts.
# Pass the Bazel config flags used by the following `bazel test` invocation so
# Skyframe reuses its analysis cache (defaults to `--config=kind-test-hooks`).
set -euo pipefail
_kind_nodes_flags=("$@")
if (( ${#_kind_nodes_flags[@]} == 0 )); then
    _kind_nodes_flags=(--config=kind-test-hooks)
fi
_kind_nodes_started=$SECONDS
bazel build "${_kind_nodes_flags[@]}" --remote_download_outputs=toplevel \
    //bazel/kind_node:node_tags //docker:kind_node_tarball //docker:kind_node_base_tarball
_kind_nodes_built=$SECONDS
SPACE_KIND_BAZEL_BIN="$(bazel info "${_kind_nodes_flags[@]}" --remote_download_outputs=toplevel bazel-bin)"
docker load -i "${SPACE_KIND_BAZEL_BIN}/docker/kind_node_base_load/tarball.tar"
docker load -i "${SPACE_KIND_BAZEL_BIN}/docker/kind_node_load/tarball.tar"
read -r SPACE_KIND_NODE_IMAGE <"${SPACE_KIND_BAZEL_BIN}/bazel/kind_node/node.tag.txt"
read -r SPACE_KIND_BASE_NODE_IMAGE <"${SPACE_KIND_BAZEL_BIN}/bazel/kind_node/base.tag.txt"
export SPACE_KIND_BAZEL_BIN SPACE_KIND_NODE_IMAGE SPACE_KIND_BASE_NODE_IMAGE SPACE_KIND_PREBUILT_NODES=1
echo "Kind node images: Bazel $((_kind_nodes_built - _kind_nodes_started))s, Docker load $((SECONDS - _kind_nodes_built))s"
unset _kind_nodes_flags _kind_nodes_started _kind_nodes_built
