#!/usr/bin/env bash
# Load the same Docker-save outputs the systemtest fixture verifies against
# its runfiles. Both host images are local before Kind starts.
set -euo pipefail
started=$SECONDS
bazel build --config=kind-test-hooks --remote_download_outputs=toplevel \
    //docker:kind_node_tarball //docker:kind_node_base_tarball
built=$SECONDS
docker load -i bazel-bin/docker/kind_node_base_load/tarball.tar
docker load -i bazel-bin/docker/kind_node_load/tarball.tar
echo "Kind node images: Bazel $((built - started))s, Docker load $((SECONDS - built))s"
