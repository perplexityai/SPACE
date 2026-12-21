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
    push="$(rlocation "$3")"
    shift 3
    node="$(rlocation "$1")"
    mirror="$(rlocation "$2")"
    CRANE="$(rlocation "$3")"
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

# Exercise real registry transfers on loopback using only the declared crane.
# The checkout-only regression suite runs the reference checks above.
(( $# )) || exit 0
export CRANE
export DOCKER_CONFIG="${TEST_TMPDIR:?}/config"
mkdir "$DOCKER_CONFIG" "$TEST_TMPDIR/registry"
coproc REGISTRY { exec "$CRANE" registry serve --address 127.0.0.1:0 --disk "$TEST_TMPDIR/registry" 2>&1; }
pid=$REGISTRY_PID
trap 'kill "$pid" 2>/dev/null || true; wait "$pid" || true' EXIT
while read -r -t 10 line <&"${REGISTRY[0]}"; do
    [[ "$line" != *"serving on port "* ]] || break
done
[[ "$line" == *"serving on port "* ]]
exec {logs}<&"${REGISTRY[0]}"
cat <&"$logs" >&2 &
host="127.0.0.1:${line##* }"
src="$host/source"
dst="$host/mirror"
tar -cf "$TEST_TMPDIR/layer.tar" -T /dev/null
"$CRANE" append -f "$TEST_TMPDIR/layer.tar" -t "$src:linux"
digest="$("$CRANE" digest "$src:linux")"
"$CRANE" index append -m "$src:linux" -t "$src:latest"
name="$src:latest@$("$CRANE" digest "$src:latest")"
export SPACE_MIRRORED_IMAGES="$TEST_TMPDIR/list"
printf '%s %s %s\n' "$name" "$digest" "$dst:latest" >"$SPACE_MIRRORED_IMAGES"
bash "$mirror" publish
pin="$(printf '%s %s' "$name" "$digest" | sha256sum | cut -c1-40)"
[[ "$("$CRANE" digest "$dst:latest")" == "$digest" ]]
[[ "$("$CRANE" digest "$dst:pin-$pin")" == "$digest" ]]

# Push the actual image to the local registry, never to the default repository.
export SPACE_KIND_NODE_IMAGE_REPOSITORY="$host/node"
bash "$node" publish "$push"
"$CRANE" config "$host/node:$tag" | jq -e --arg tag "$tag" '
    .config.Labels |
    .["org.opencontainers.image.title"] == "space-kind-node" and
    .["org.opencontainers.image.version"] == $tag'
# A hit must not call the push launcher again.
bash "$node" publish "$TEST_TMPDIR/must-not-run"
