#!/usr/bin/env bash
# Check the Bazel launcher's complete name/tag contract without Docker or GHCR.
set -euo pipefail
unset GHCR_TOKEN SPACE_MIRRORED_IMAGES SPACE_KIND_NODE_IMAGE_REPOSITORY
if (( $# )); then
    # --- begin runfiles.bash initialization v3 ---
    set -uo pipefail; set +e; f=bazel_tools/tools/bash/runfiles/runfiles.bash
    # shellcheck disable=SC1090
    source "${RUNFILES_DIR:-/dev/null}/$f" 2>/dev/null || \
      source "$(grep -sm1 "^$f " "${RUNFILES_MANIFEST_FILE:-/dev/null}" | cut -f2- -d' ')" 2>/dev/null || \
      source "$0.runfiles/$f" 2>/dev/null || \
      source "$(grep -sm1 "^$f " "$0.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \
      source "$(grep -sm1 "^$f " "$0.exe.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \
      { echo>&2 "ERROR: cannot find $f"; exit 1; }; f=; set -e
    # --- end runfiles.bash initialization v3 ---
    launcher="$(rlocation "$1")"
    list="$(rlocation "$2")"
    shift 2
    node="$(rlocation "$1")"
else
    root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
    launcher="$root/ci/scripts/infra-images.sh"
    list="$root/ci/mirrored-images.txt"
    node="$root/infra/space/kind/scripts/kind-node-image.sh"
fi
inputs="$(bash "$node" inputs)"
tag="$({
    # The hash includes workspace-relative filenames.
    cd "$(dirname "$node")/../../../.."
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
done <"$list"

actual="$("$launcher" "$@" refs)"
diff -u <(printf '%s\n' "$expected") <(printf '%s\n' "$actual")
