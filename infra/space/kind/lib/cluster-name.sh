# shellcheck shell=bash
# Keep the operator setting and the legacy smoke-runner alias on one target.
space_kind_resolve_cluster_name() {
  if [[ -n "${SPACE_KIND_CLUSTER:-}" && -n "${KIND_CLUSTER:-}" &&
        "$SPACE_KIND_CLUSTER" != "$KIND_CLUSTER" ]]; then
    printf 'ERROR: conflicting Kind cluster names: SPACE_KIND_CLUSTER=%q KIND_CLUSTER=%q\n' \
      "$SPACE_KIND_CLUSTER" "$KIND_CLUSTER" >&2
    return 1
  fi

  export SPACE_KIND_CLUSTER="${SPACE_KIND_CLUSTER:-${KIND_CLUSTER:-space-local}}"
  export KIND_CLUSTER="$SPACE_KIND_CLUSTER"
}
