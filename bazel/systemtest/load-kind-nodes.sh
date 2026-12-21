#!/usr/bin/env bash
# Load the same Docker-save outputs the systemtest fixture verifies against
# its runfiles. Both host images are local before Kind starts.
set -euo pipefail
started=$SECONDS
bazel build --config=kind-test-hooks --remote_download_outputs=toplevel \
    //bazel/kind_node:node_tags //docker:kind_node_tarball //docker:kind_node_base_tarball
built=$SECONDS
docker load -i bazel-bin/docker/kind_node_base_load/tarball.tar
docker load -i bazel-bin/docker/kind_node_load/tarball.tar
read -r SPACE_KIND_NODE_IMAGE <bazel-bin/bazel/kind_node/node.tag.txt
read -r SPACE_KIND_BASE_NODE_IMAGE <bazel-bin/bazel/kind_node/base.tag.txt
export SPACE_KIND_NODE_IMAGE SPACE_KIND_BASE_NODE_IMAGE SPACE_KIND_PREBUILT_NODES=1
echo "Kind node images: Bazel $((built - started))s, Docker load $((SECONDS - built))s"
