#!/usr/bin/env bash
# Run the portable typed smoke inventory against the local Kind/Firecracker stack.
# Usage: scripts/tests/smoke-kind-typed.sh [all|ecw|network_policy|local|native] [INDEX/COUNT]
#        scripts/tests/smoke-kind-typed.sh SCENARIO_ID
#   A scenario ID (one with a dot, such as local.no_free_slot_refuses_cold_create)
#   runs that one scenario (including manual-tier ones, which run only by name),
#   with its category target's preparation: native.* and native_*.* on the
#   native API surface, local.* on the ECW surface, and any other ID on
#   SPACE_SMOKE_API_SURFACE (defaulting to ecw). node.* IDs are refused.
#   It takes no shard.
#   Every target needs an admin session token: SPACE_API_TOKEN, or
#   SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE to read one from, or the seeded root
#   account this script logs in as when neither is set.
# Each shard needs its own isolated Kind stack; scenarios within it stay serial.
#   `all` is the full inventory: every scenario on the ECW API surface, then every scenario
#   that also supports the native /v1 surface on that surface. The two passes are separate
#   runner processes because the surface is process-wide; `all` runs both, repeats both
#   passes' summaries (counts and every scenario that did not pass) at the end, and exits
#   with the first nonzero status. `native` runs only the second pass.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
# shellcheck source=../../infra/space/kind/lib/cluster-name.sh
source "$REPO_ROOT/infra/space/kind/lib/cluster-name.sh"
space_kind_resolve_cluster_name
TARGET="${1:-ecw}"
SHARD_ARGS=()
if (( $# > 2 )); then
  echo "ERROR: expected a target and optional shard INDEX/COUNT" >&2
  exit 2
fi
if [[ -n "${2:-}" ]]; then
  SHARD_ARGS=(--shard "$2")
fi

if [[ ! -c /dev/kvm || ! -r /dev/kvm || ! -w /dev/kvm ]]; then
  echo "ERROR: the typed Kind smoke requires readable and writable /dev/kvm" >&2
  echo "       Run it on a Linux KVM devbox, not a laptop-only Kind cluster." >&2
  exit 2
fi
if [[ -n "${SPACE_SMOKE_BIN:-}" ]]; then
  if [[ ! -x "${SPACE_SMOKE_BIN}" ]]; then
    echo "ERROR: SPACE_SMOKE_BIN is not executable: ${SPACE_SMOKE_BIN}" >&2
    exit 2
  fi
elif ! command -v uv >/dev/null 2>&1; then
  echo "ERROR: uv is required; run infra/space/kind/scripts/install-prereqs.sh" >&2
  exit 2
fi
for bin in curl jq; do
  if ! command -v "$bin" >/dev/null 2>&1; then
    echo "ERROR: the typed Kind smoke needs ${bin} to obtain an admin token" >&2
    exit 2
  fi
done

# Paths removed on exit. One trap for the whole script: a second `trap ... EXIT`
# replaces the first rather than adding to it, so each owner appends here
# instead of installing its own.
CLEANUP_PATHS=()
trap 'rm -rf ${CLEANUP_PATHS[@]+"${CLEANUP_PATHS[@]}"}' EXIT

# As in ci/scripts/run-python-tests.sh: CI checks that uv.lock still matches
# pyproject.toml (--locked); local runs use the lock as committed (--frozen),
# which a host uv with its own resolver settings would otherwise rewrite.
UV_LOCK_MODE=--frozen
if [[ -n "${CI:-}" ]]; then
  UV_LOCK_MODE=--locked
fi

# An admin session token, for every target rather than just the native pass:
# the local scenarios that drive `/admin/api/v1` through the adapter need one
# too, and a scenario that cannot authenticate reports inconclusive
# rather than failing, which would read as "not covered" every local run.
# Minted here from the seeded root account when the caller supplied neither
# form, so a bench run matches what CI hands the suite.
resolve_admin_token() {
  if [[ -z "${SPACE_API_TOKEN:-}" && -n "${SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE:-}" && -s "${SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE}" ]]; then
    SPACE_API_TOKEN="$(<"$SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE")"
    export SPACE_API_TOKEN
  fi
  if [[ -z "${SPACE_API_TOKEN:-}" ]]; then
    local api_url="${API_URL:-http://127.0.0.1:8080}"
    # The body is built by jq and sent to curl on stdin, as in
    # infra/space/kind/scripts/wait-node-publication.sh, so a password
    # containing a quote or backslash still makes valid JSON.
    SPACE_API_TOKEN="$(jq -nc \
        --arg email "${ADMIN_EMAIL:-root@local}" \
        --arg password "${ADMIN_PASSWORD:-${SPACE_CONSOLE_PASSWORD:-password}}" \
        '{email: $email, password: $password}' \
      | curl -fsS -m 10 -X POST "${api_url}/auth/v1/sessions" \
          -H 'content-type: application/json' --data-binary @- \
      | jq -r '.token // empty')" || SPACE_API_TOKEN=""
    export SPACE_API_TOKEN
  fi
  if [[ -z "${SPACE_API_TOKEN:-}" ]]; then
    echo "ERROR: could not obtain an admin session token from the Kind API" >&2
    echo "       Set SPACE_API_TOKEN or SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE." >&2
    exit 2
  fi
  # The adapter's admin requests read only the file, and the native pass and
  # this script's own admin calls prefer SPACE_API_TOKEN, so two different
  # tokens would split one run across two credentials.
  if [[ -n "${SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE:-}" && -s "${SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE}" \
        && "$(<"$SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE")" != "$SPACE_API_TOKEN" ]]; then
    echo "ERROR: SPACE_API_TOKEN and SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE hold different tokens" >&2
    echo "       Set one of them, or make them agree." >&2
    exit 2
  fi
  if [[ -z "${SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE:-}" || ! -s "${SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE}" ]]; then
    SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE="$(mktemp)"
    # Registered before anything is written to it: under `set -e` a failed
    # chmod or write exits here, and the trap must still find the file.
    CLEANUP_PATHS+=("$SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE")
    chmod 0600 "$SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE"
    printf '%s' "$SPACE_API_TOKEN" >"$SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE"
    export SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE
  fi
}

require_native_token() {
  resolve_admin_token
  # The native client defaults its data plane to the API URL; on Kind the public data
  # plane is port-forwarded separately (same default the ECW surface uses).
  export SPACE_DATA_PLANE_URL="${SPACE_DATA_PLANE_URL:-http://127.0.0.1:8090}"
}

# Recovery participates in the normal native inventory on this dedicated Kind
# bench. Snapshot its identity here; every mutation revalidates that identity.
prepare_native_kind() {
  require_native_token
  local target="kind-$SPACE_KIND_CLUSTER"
  if [[ -n "${SPACE_SMOKE_NATIVE_RECOVERY_CONTEXT:-}" && "$SPACE_SMOKE_NATIVE_RECOVERY_CONTEXT" != "$target" ]]; then
    echo "ERROR: native recovery context does not match SPACE_KIND_CLUSTER" >&2
    exit 2
  fi
  local uid
  uid="$(kubectl --context "$target" get namespace kube-system -o jsonpath='{.metadata.uid}')"
  if [[ -z "$uid" || ( -n "${SPACE_SMOKE_NATIVE_RECOVERY_CLUSTER_UID:-}" && "$SPACE_SMOKE_NATIVE_RECOVERY_CLUSTER_UID" != "$uid" ) ]]; then
    echo "ERROR: native recovery cluster identity does not match the Kind bench" >&2
    exit 2
  fi
  export SPACE_SMOKE_NATIVE_RECOVERY=1
  export SPACE_SMOKE_NATIVE_TENANT_FIXTURES=1
  export SPACE_SMOKE_NATIVE_RECOVERY_CONTEXT="$target"
  export SPACE_SMOKE_NATIVE_RECOVERY_CLUSTER_UID="$uid"
}

# `local.private_template_build_isolation` needs a second organization with a
# service user. Organizations are not per-run fixtures (a deleted template keeps
# its ownership record), so one stable organization per bench, found by slug or
# created on first use, serves every run. Every target resolves an admin token
# before this runs, so the token check below only matters to a direct caller.
BUILD_FOREIGN_ORG_SLUG="space-smoke-build-foreign"

ensure_build_foreign_org() {
  [[ -n "${SPACE_SMOKE_BUILD_FOREIGN_ORG_ID:-}" ]] && return 0
  local token="${SPACE_API_TOKEN:-}"
  if [[ -z "$token" && -n "${SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE:-}" ]]; then
    token="$(<"$SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE")"
  fi
  [[ -n "$token" ]] || return 0
  for bin in curl jq; do
    if ! command -v "$bin" >/dev/null 2>&1; then
      echo "ERROR: $bin is required to provision the build test organization" >&2
      exit 2
    fi
  done
  local admin="${API_URL:-http://127.0.0.1:8080}/admin/api/v1"
  admin_call() {
    local args=(-fsS --connect-timeout 5 --max-time 30 -X "$1" "$admin/$2"
      -H "Authorization: Bearer $token"
      -H 'Content-Type: application/json'
      -H "Idempotency-Key: $(cat /proc/sys/kernel/random/uuid)")
    if [[ $# -ge 3 ]]; then
      args+=(-d "$3")
    fi
    curl "${args[@]}"
  }
  local org_id
  org_id="$(admin_call GET orgs | jq -r --arg slug "$BUILD_FOREIGN_ORG_SLUG" \
    'first(.[] | select(.slug == $slug) | .id) // empty')"
  if [[ -z "$org_id" ]]; then
    org_id="$(admin_call POST orgs "$(jq -nc --arg slug "$BUILD_FOREIGN_ORG_SLUG" \
      '{name: "space-smoke build test organization", slug: $slug}')" | jq -r '.id')"
  fi
  if [[ "$(admin_call GET "orgs/$org_id/users" | jq 'length')" == 0 ]]; then
    # The scenario seeds its own API keys for this user; the password is never used.
    admin_call POST "orgs/$org_id/users" "$(jq -nc \
      --arg email "service@${BUILD_FOREIGN_ORG_SLUG}.local" \
      --arg password "$(head -c 32 /dev/urandom | base64 | tr -dc 'A-Za-z0-9')" \
      '{email: $email, password: $password, display_name: "space-smoke build service user", role: "member"}')" \
      >/dev/null
  fi
  export SPACE_SMOKE_BUILD_FOREIGN_ORG_ID="$org_id"
  echo "--- build test organization ${BUILD_FOREIGN_ORG_SLUG}: ${org_id}"
}

run_space_smoke() {
  if [[ -n "${SPACE_SMOKE_BIN:-}" ]]; then
    "$SPACE_SMOKE_BIN" "$@"
  else
    uv run "$UV_LOCK_MODE" --python 3.11 -m space_smoke "$@"
  fi
}

run_surface() {
  local surface="$1"; shift
  echo "--- typed smoke on the ${surface} API surface"
  SPACE_SMOKE_API_SURFACE="$surface" run_space_smoke run "$@" "${SHARD_ARGS[@]}"
}

cd "$REPO_ROOT"
export SPACE_SMOKE_BACKEND=kind

case "$TARGET" in
  all)
    # Check the native prerequisites before the long ECW pass so a missing token
    # fails in seconds, not after the whole inventory has run.
    prepare_native_kind
    ensure_build_foreign_org
    logs="$(mktemp -d)"
    CLEANUP_PATHS+=("$logs")
    ecw_rc=0
    native_rc=0
    run_surface ecw --all 2>&1 | tee "$logs/ecw" || ecw_rc=$?
    run_surface native --all 2>&1 | tee "$logs/native" || native_rc=$?
    # Each pass ends on its SUITE count and a NOT PASSED block, but by now the ECW
    # pass's is above the whole native pass. Repeat both where the log ends, minus
    # the GitHub annotation lines, which would otherwise be raised twice. A pass
    # that stopped before running anything has no SUITE line; show its last lines.
    echo
    echo "=== typed smoke summary: ecw exit ${ecw_rc}, native exit ${native_rc} ==="
    for surface in ecw native; do
      echo "--- ${surface} API surface"
      if grep -q '^SUITE: ' "$logs/$surface"; then
        sed -n '/^SUITE: /,$p' "$logs/$surface" | grep -v '^::' || true
      else
        tail -n 20 "$logs/$surface"
      fi
    done
    if [[ "$ecw_rc" -ne 0 ]]; then
      exit "$ecw_rc"
    fi
    exit "$native_rc"
    ;;
  native)
    prepare_native_kind
    # Not `exec`: that replaces the shell before its EXIT trap runs, and the
    # trap is what removes a minted token file.
    SPACE_SMOKE_API_SURFACE=native run_space_smoke run --all "${SHARD_ARGS[@]}"
    exit $?
    ;;
  ecw|network_policy|local)
    resolve_admin_token
    if [[ "$TARGET" == local ]]; then
      ensure_build_foreign_org
    fi
    SPACE_SMOKE_API_SURFACE=ecw run_space_smoke run --category "$TARGET" "${SHARD_ARGS[@]}"
    exit $?
    ;;
  *.*)
    if (( ${#SHARD_ARGS[@]} > 0 )); then
      echo "ERROR: a single scenario takes no shard: $TARGET" >&2
      exit 2
    fi
    # The same preparation its category target does, so a scenario run by
    # name finds the prerequisites a category run would have provisioned.
    # Validate the scenario ID, backend, API surface, and Kind substrate
    # before minting admin credentials or seeding test organizations.
    surface="${SPACE_SMOKE_API_SURFACE:-ecw}"
    case "$TARGET" in
      node.*)
        echo "ERROR: node.* scenarios target a standalone node bench, not smoke-kind-typed.sh: $TARGET" >&2
        exit 2
        ;;
      native.*|native_*.*)
        surface=native
        ;;
      local.*)
        surface=ecw
        ;;
    esac
    # shellcheck source=../../infra/space/kind/lib/substrate.sh
    source "$REPO_ROOT/infra/space/kind/lib/substrate.sh"
    deployed_substrate="$(space_kind_deployed_substrate "$SPACE_KIND_CLUSTER")" || exit 2
    uv run "$UV_LOCK_MODE" --python 3.11 python -c '
import sys
from space_smoke.scenarios import REGISTRY

target, surface, deployed_substrate = sys.argv[1], sys.argv[2], sys.argv[3]
try:
    scenario = REGISTRY.get(target)
except KeyError:
    print(f"ERROR: unknown smoke scenario: {target}", file=sys.stderr)
    raise SystemExit(2) from None
if "kind" not in scenario.backends:
    backends = ", ".join(sorted(scenario.backends))
    print(f"ERROR: {target} runs only on backend(s) {backends}, not kind", file=sys.stderr)
    raise SystemExit(2)
if surface not in scenario.api_surfaces:
    surfaces = ", ".join(sorted(scenario.api_surfaces))
    print(f"ERROR: {target} supports API surface(s) {surfaces}, not {surface}", file=sys.stderr)
    raise SystemExit(2)
if deployed_substrate and deployed_substrate not in scenario.substrates:
    substrates = ", ".join(sorted(scenario.substrates))
    print(
        f"ERROR: {target} runs only on substrate(s) {substrates}, "
        f"not the deployed {deployed_substrate} Kind bench",
        file=sys.stderr,
    )
    raise SystemExit(2)
' "$TARGET" "$surface" "$deployed_substrate"
    case "$TARGET" in
      native.*|native_*.*)
        prepare_native_kind
        ;;
      local.*)
        resolve_admin_token
        ensure_build_foreign_org
        ;;
      *)
        if [[ "$surface" == native ]]; then
          prepare_native_kind
        else
          resolve_admin_token
        fi
        ;;
    esac
    echo "--- typed smoke on the ${surface} API surface"
    echo "=== RUN ${TARGET} ==="
    rc=0
    SPACE_SMOKE_API_SURFACE="$surface" run_space_smoke run "$TARGET" || rc=$?
    echo "=== END ${TARGET} (exit ${rc}) ==="
    exit "$rc"
    ;;
  *)
    echo "ERROR: unknown typed smoke target: $TARGET" >&2
    echo "       use all, ecw, network_policy, local, native, or a scenario ID" >&2
    exit 2
    ;;
esac
