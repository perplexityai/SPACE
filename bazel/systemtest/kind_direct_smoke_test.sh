#!/usr/bin/env bash
set -euo pipefail

# --- begin runfiles.bash initialization v3 ---
# Copy-pasted from the Bazel Bash runfiles library v3.
set -uo pipefail; set +e; f=bazel_tools/tools/bash/runfiles/runfiles.bash
# shellcheck disable=SC1090
source "${RUNFILES_DIR:-/dev/null}/$f" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "${RUNFILES_MANIFEST_FILE:-/dev/null}" | cut -f2- -d' ')" 2>/dev/null || \
  source "$0.runfiles/$f" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "$0.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "$0.exe.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \
  { echo>&2 "ERROR: cannot find $f"; exit 1; }; f=; set -e
# --- end runfiles.bash initialization v3 ---

# Substituted by expand_template; the systemtest launcher does not apply the
# inner sh_binary's env, so the rlocations are baked into the script.
IMAGES_MANIFEST_RLOCATION="@@IMAGES_MANIFEST_RLOCATION@@"
SPACE_SMOKE_BIN_RLOCATION="@@SPACE_SMOKE_BIN_RLOCATION@@"

manifest_path="$(rlocation "${IMAGES_MANIFEST_RLOCATION}")"
if [[ ! -f "${manifest_path}" ]]; then
  echo "ERROR: Kind service image manifest not found at ${manifest_path}" >&2
  exit 1
fi

smoke_bin="$(rlocation "${SPACE_SMOKE_BIN_RLOCATION}")"
if [[ ! -x "${smoke_bin}" ]]; then
  echo "ERROR: space_smoke binary not found or not executable at ${smoke_bin}" >&2
  exit 1
fi
export SPACE_SMOKE_BIN="${smoke_bin}"

: "${KUBECONFIG:?KUBECONFIG was not injected by the rules_systemtest Kind fixture}"
: "${SPACE_KIND_CLUSTER:?SPACE_KIND_CLUSTER was not injected by the rules_systemtest Kind fixture}"
: "${SPACE_API_URL:?SPACE_API_URL was not injected by the rules_systemtest Kind fixture}"
: "${SPACE_DATA_PLANE_URL:?SPACE_DATA_PLANE_URL was not injected by the rules_systemtest Kind fixture}"
: "${KIND_DIRECT_CLUSTER_API_HOST:?KIND_DIRECT_CLUSTER_API_HOST was not injected by systemtest.ports}"
: "${KIND_DIRECT_CLUSTER_API_PORT:?KIND_DIRECT_CLUSTER_API_PORT was not injected by systemtest.ports}"

: "${SMOKE_SHARD:?SMOKE_SHARD (INDEX/COUNT) is set by the kind_direct_smoke_shard_*_test target}"

if [[ ! -f "${KUBECONFIG}" ]]; then
  echo "ERROR: KUBECONFIG file does not exist: ${KUBECONFIG}" >&2
  exit 1
fi

echo "Kind systemtest fixture ready:"
echo "  cluster:    ${SPACE_KIND_CLUSTER}"
echo "  kubeconfig: ${KUBECONFIG}"
echo "  api_url:    ${SPACE_API_URL} (${KIND_DIRECT_CLUSTER_API_HOST}:${KIND_DIRECT_CLUSTER_API_PORT})"
echo "  dp_url:     ${SPACE_DATA_PLANE_URL}"
echo "  manifest:   ${manifest_path}"
echo "  shard:      ${SMOKE_SHARD}"

if [[ "${SPACE_SYSTEMTEST_DRY_RUN:-0}" == "1" ]]; then
  echo "SPACE_SYSTEMTEST_DRY_RUN=1: fixture injection verified."
  exit 0
fi

cd "${RUNFILES_DIR:?}/_main"
for tool in kind kubectl grpcurl kind_helm jq python3; do
  bin="$PWD/bazel/system_tools/$tool/bin"
  [[ -x "$bin/${tool#kind_}" ]] || { echo "missing pinned tool: $tool" >&2; exit 1; }
  export PATH="$bin:$PATH"
done
export SPACE_TILT_STATE_DIR="${KUBECONFIG%/*}"
if [[ -f "$SPACE_TILT_STATE_DIR/observability.status" ]]; then
  export SPACE_KIND_BACKENDS_STATUS="$SPACE_TILT_STATE_DIR/observability.status"
fi

export SPACE_API_URL
export SPACE_DATA_PLANE_URL
export KUBECONFIG

# 1. Verify the documented first_sandbox.py quickstart example.
admin_token="$(
  curl -fsS -X POST "${SPACE_API_URL}/auth/v1/sessions" \
    -H 'content-type: application/json' \
    -d '{"email":"root@local","password":"password"}' \
    | jq -r '.token // empty'
)"
if [[ -z "${admin_token}" ]]; then
  echo "ERROR: could not obtain admin session token from ${SPACE_API_URL}" >&2
  exit 1
fi
printf 'y\n' | SPACE_API_TOKEN="${admin_token}" python3 examples/first_sandbox.py

# 2. Run the typed Kind smoke suite (routine tier).
log_dir="${TEST_UNDECLARED_OUTPUTS_DIR:-${TEST_TMPDIR:-/tmp}}"
smoke_tmp="$(mktemp -d "${TEST_TMPDIR:-/tmp}/space-smoke-XXXXXX")"
trap 'rm -rf "${smoke_tmp}"' EXIT
export SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE="${smoke_tmp}/space-smoke-admin-token"
(umask 077 && printf '%s\n' "${admin_token}" >"${SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE}")
export SPACE_SMOKE_KIND_COLD_RECEIPTS="${smoke_tmp}/space-smoke-cold-receipts"
install -d -m 0700 "${SPACE_SMOKE_KIND_COLD_RECEIPTS}"
# The fresh fixture already checked live image provenance and deployment modes.
export SPACE_SMOKE_FIXTURE_VERIFIED=1

smoke_log="${log_dir}/smoke-kind.log"
set +e
bash scripts/tests/smoke-kind-typed.sh all "${SMOKE_SHARD}" 2>&1 | tee "${smoke_log}"
smoke_rc="${PIPESTATUS[0]}"
set -e

if [[ "${smoke_rc}" -ne 0 ]]; then
  if [[ -f "infra/space/kind/scripts/collect-failure-telemetry.py" ]]; then
    python3 infra/space/kind/scripts/collect-failure-telemetry.py \
      --out "${log_dir}/kind-node-diagnostics/telemetry" \
      --log "${smoke_log}" || true
  fi
  exit "${smoke_rc}"
fi
