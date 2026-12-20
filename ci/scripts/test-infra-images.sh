#!/usr/bin/env bash
# Check the Bazel launcher's complete name/tag contract without Docker or GHCR.
set -euo pipefail
unset GHCR_TOKEN SPACE_MIRRORED_IMAGES SPACE_KIND_NODE_IMAGE_REPOSITORY
if [[ -n "${TEST_SRCDIR:-}" ]]; then
    cd "$TEST_SRCDIR/$TEST_WORKSPACE"
    launcher=ci/scripts/infra_images
else
    cd "$(dirname "${BASH_SOURCE[0]}")/../.."
    launcher=ci/scripts/infra-images.sh
fi
node=infra/space/kind/scripts/kind-node-image.sh
inputs="$(bash "$node" inputs)"
tag="$({
    while IFS= read -r path; do sha256sum "$path"; done <<<"$inputs"
    echo 'format: zstd'
} | sha256sum | cut -c1-16)"
expected="ghcr.io/perplexityai/space-kind-node:$tag"
[[ "$(bash "$node" ref)" == "$expected" ]]

# Pinned indexes use a pairing tag; ordinary names resolve by manifest digest.
repository=ghcr.io/perplexityai/space-ci-mirror
while read -r name digest destination _; do
    [[ -n "$name" && "$name" != '#'* ]] || continue
    [[ "$destination" == "$repository":?* ]]
    use="$repository@$digest"
    if [[ "$name" == *@* ]]; then
        pin="$(printf '%s %s' "$name" "$digest" | sha256sum | cut -c1-40)"
        use="$repository:pin-$pin"
    fi
    expected+=$'\n'"$destination $use"
done <ci/mirrored-images.txt

actual="$("$launcher" refs)"
diff -u <(printf '%s\n' "$expected") <(printf '%s\n' "$actual")
