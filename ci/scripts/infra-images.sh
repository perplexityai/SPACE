#!/usr/bin/env bash
set -euo pipefail

if (( $# >= 3 )); then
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
    node="$(rlocation "$1")"
    mirror="$(rlocation "$2")"
    CRANE="$(rlocation "$3")"
    export CRANE
    shift 3
else
    # Direct checkout invocation by the shell regression suite.
    root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
    node="$root/infra/space/kind/scripts/kind-node-image.sh"
    mirror="$root/ci/scripts/mirror-images.sh"
fi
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
: "${CRANE:?run the publisher with Bazel}"
echo "::add-mask::$GHCR_TOKEN"
auth="$(printf '%s:%s' "${GITHUB_ACTOR:?}" "$GHCR_TOKEN" | base64 -w0)"
echo "::add-mask::$auth"
DOCKER_CONFIG="$(mktemp -d "${RUNNER_TEMP:?}/$1-config.XXXXXX")"
export DOCKER_CONFIG
trap 'rm -rf "$DOCKER_CONFIG"' EXIT
(umask 077; printf '{"auths":{"ghcr.io":{"auth":"%s"}}}\n' "$auth" >"$DOCKER_CONFIG/config.json")
unset GHCR_TOKEN
if [[ "$publisher" == "$node" ]]; then
    # The separately prepared oci_push launcher owns its own runfiles.
    unset RUNFILES_DIR RUNFILES_MANIFEST_FILE JAVA_RUNFILES
    bash "$node" publish "${2:?missing Kind node push launcher}"
else
    bash "$mirror" publish
fi
