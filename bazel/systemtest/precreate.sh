#!/usr/bin/env bash
# Create only the fresh cluster. No Tilt daemon, Helm releases or test
# credentials belong to this step: the fixture owns them after handoff.
set -euo pipefail

root="${RUNFILES_DIR:-$0.runfiles}/_main"
cd "$root"
REPO_ROOT=$PWD
for tool in kind kubectl kind_helm jq python3; do
  bin="$REPO_ROOT/bazel/system_tools/$tool/bin"
  [[ -x "$bin/${tool#kind_}" ]] || { echo "missing pinned tool: $tool" >&2; exit 1; }
  export PATH="$bin:$PATH"
done
export API_URL=http://localhost:8080
# shellcheck source=../../infra/space/kind/lib/cluster-name.sh
source infra/space/kind/lib/cluster-name.sh
space_kind_resolve_cluster_name
# shellcheck source=../../scripts/tests/lib/bootstrap-kind-stack.sh
source scripts/tests/lib/bootstrap-kind-stack.sh

# Reject a warm cluster, even in the workflow's early precreate process
# (where the plugin has not taken the cluster lock yet).
clusters="$(kind get clusters)"
if grep -Fxq -- "$KIND_CLUSTER" <<<"$clusters"; then
  echo "refusing to reuse Kind cluster $KIND_CLUSTER" >&2
  exit 1
fi
: "${SPACE_KIND_NODE_IMAGE:?expected a Bazel-built Kind node image}"
: "${SPACE_KIND_BASE_NODE_IMAGE:?expected a Bazel-built base image}"
export SPACE_KIND_PREBUILT_NODES=1

# CI opts into pulling while Kind boots. Keep plugin-driven pulls in the
# foreground so cancellation reaches every worker in the plugin's group.
pull_pid=""
cleanup_pull() {
  if [[ -n "$pull_pid" ]]; then
    # The installer fans out into several pulls. Stop its entire group,
    # or just the child if it hasn't reached setsid yet.
    kill -- -"$pull_pid" 2>/dev/null || kill "$pull_pid" 2>/dev/null || true
    wait "$pull_pid" 2>/dev/null || true
  fi
}
if [[ "${SPACE_KIND_TELEMETRY_MODE:-off}" == otel && "${SPACE_KIND_PREPULL_OBSERVABILITY:-0}" == 1 ]]; then
  trap cleanup_pull EXIT
  setsid bash infra/space/kind/scripts/install-observability.sh --pull-only &
  pull_pid=$!
fi
# Keep the local host boundary shared: udev, mount paths, Firecracker
# vendor staging, sysctl floors, node image inspection and mirror loads.
kind_stack_prepare_cluster "" "$REPO_ROOT/bazel/systemtest/kind-cluster.yaml.tmpl"
if [[ -n "$pull_pid" ]]; then
  wait "$pull_pid"
  pull_pid=""
fi
if [[ "${SPACE_KIND_TELEMETRY_MODE:-off}" == otel ]]; then
  started=$SECONDS
  if [[ "${SPACE_KIND_OBSERVABILITY_LAYOUT:-full}" == ci ]]; then
    kind_stack_wait_for_infra_nodes >/dev/null
  fi
  bash infra/space/kind/scripts/install-observability.sh --load-only
  echo "[kind-stage] observability-load seconds=$((SECONDS - started))"
fi
