#!/usr/bin/env bash
# bazel run starts in the workspace inside the runfiles tree. Keep paths
# relative so the publication inputs are exactly the files declared in BUILD.
set -euo pipefail

node=infra/space/kind/scripts/kind-node-image.sh
mirror=ci/scripts/mirror-images.sh
case "${1:-}" in
    refs)
        # No registry or Docker access. Use the same functions as publish.
        bash "$node" ref
        bash "$mirror" entries | awk '{print $3, $4}'
        exit 0
        ;;
    publish-node) publisher="$node" ;;
    publish-mirror) publisher="$mirror" ;;
    *) echo "usage: $0 refs|publish-node|publish-mirror" >&2; exit 2 ;;
esac

if [[ "${GITHUB_REPOSITORY:-}" != perplexityai/SPACE ||
      "${GITHUB_EVENT_NAME:-}" != push || "${GITHUB_REF:-}" != refs/heads/main ]]; then
    echo "CI image publication requires a push to main in perplexityai/SPACE" >&2
    exit 1
fi
: "${GHCR_TOKEN:?missing GHCR token}"
exec bash "$publisher" publish
