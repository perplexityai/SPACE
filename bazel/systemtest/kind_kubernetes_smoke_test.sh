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
api_host="${KIND_KUBERNETES_CLUSTER_API_HOST:-${KIND_KUBERNETES_NO_TELEMETRY_CLUSTER_API_HOST:-}}"
api_port="${KIND_KUBERNETES_CLUSTER_API_PORT:-${KIND_KUBERNETES_NO_TELEMETRY_CLUSTER_API_PORT:-}}"
: "${api_host:?KIND_KUBERNETES_*_CLUSTER_API_HOST was not injected by systemtest.ports}"
: "${api_port:?KIND_KUBERNETES_*_CLUSTER_API_PORT was not injected by systemtest.ports}"

if [[ ! -f "${KUBECONFIG}" ]]; then
  echo "ERROR: KUBECONFIG file does not exist: ${KUBECONFIG}" >&2
  exit 1
fi

if [[ -n "${SMOKE_SHARD:-}" && -n "${SMOKE_SCENARIO:-}" ]] || [[ -z "${SMOKE_SHARD:-}" && -z "${SMOKE_SCENARIO:-}" ]]; then
  echo "ERROR: set exactly one of SMOKE_SHARD or SMOKE_SCENARIO" >&2
  exit 1
fi

echo "Kind Kubernetes systemtest fixture ready:"
echo "  cluster:    ${SPACE_KIND_CLUSTER}"
echo "  kubeconfig: ${KUBECONFIG}"
echo "  api_url:    ${SPACE_API_URL} (${api_host}:${api_port})"
echo "  dp_url:     ${SPACE_DATA_PLANE_URL}"
echo "  manifest:   ${manifest_path}"
echo "  target:     ${SMOKE_SHARD:-${SMOKE_SCENARIO}}"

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

log_dir="${TEST_UNDECLARED_OUTPUTS_DIR:-${TEST_TMPDIR:-/tmp}}"

collect_failure_telemetry() {
  local log_file="${1:-}"
  if [[ -f "infra/space/kind/scripts/collect-failure-telemetry.py" ]]; then
    local -a telemetry_args=(--out "${log_dir}/kind-node-diagnostics/telemetry")
    if [[ -n "${log_file}" && -f "${log_file}" ]]; then
      telemetry_args+=(--log "${log_file}")
    fi
    python3 infra/space/kind/scripts/collect-failure-telemetry.py "${telemetry_args[@]}" || true
  fi
}

# 1. Run the baseline Kind E2E smoke once per matrix (shard 1/N) against the
# already-bootstrapped cluster. Shards 2..N and single-scenario runs skip it
# because the rules_systemtest Kind fixture already ran full
# image provenance verification on this fresh cluster.
if [[ "${SMOKE_SHARD:-}" == 1/* ]]; then
  baseline_log="${log_dir}/smoke-kind-e2e.log"
  set +e
  SKIP_BOOTSTRAP=1 \
    API_URL="${SPACE_API_URL}" \
    DATA_PLANE_URL="${SPACE_DATA_PLANE_URL}" \
    BOOTSTRAP_TIMEOUT=1800 \
    bash scripts/tests/smoke-kind-e2e.sh 2>&1 | tee "${baseline_log}"
  baseline_rc=${PIPESTATUS[0]}
  set -e
  if [[ "${baseline_rc}" -ne 0 ]]; then
    collect_failure_telemetry "${baseline_log}"
    exit "${baseline_rc}"
  fi
fi

# 2. Run the assigned typed Kind smoke shard or firewall-rules scenario.
smoke_tmp="$(mktemp -d "${TEST_TMPDIR:-/tmp}/space-smoke-XXXXXX")"
trap 'rm -rf "${smoke_tmp}"' EXIT
export SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE="${smoke_tmp}/space-smoke-admin-token"
export SPACE_SMOKE_KIND_COLD_RECEIPTS="${smoke_tmp}/space-smoke-cold-receipts"
# The fresh fixture already checked live image provenance and deployment modes.
export SPACE_SMOKE_FIXTURE_VERIFIED=1

# Only the Bazel baseline selects this manual-tier scenario. It uses the
# injected smoke binary and the same live cluster as the rest of the suite.
if [[ -n "${baseline_log:-}" ]]; then
  SMOKE_SHARD="" SMOKE_SCENARIO=local.ui_service_serves_console \
    bash scripts/tests/lib/kind-typed-shard.sh "${log_dir}/smoke-kind-ui.log"
fi

smoke_log="${log_dir}/smoke-kind.log"
set +e
bash scripts/tests/lib/kind-typed-shard.sh "${smoke_log}"
smoke_rc=$?
set -e

if [[ "${smoke_rc}" -ne 0 ]]; then
  collect_failure_telemetry "${smoke_log}"
  exit "${smoke_rc}"
fi
