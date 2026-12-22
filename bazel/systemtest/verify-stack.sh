#!/usr/bin/env bash
# No Tilt idle wait: the fixture has applied the full release set and
# waited on each rollout. Verify live state independently of those writes.
set -euo pipefail
REPO_ROOT=$PWD
KIND_CLUSTER="${SPACE_KIND_CLUSTER:?}"
# shellcheck source=../../scripts/tests/lib/bootstrap-kind-stack.sh
source scripts/tests/lib/bootstrap-kind-stack.sh
for check in storage_mode rust_build node_storage_keys; do
  mismatch="$("bootstrap_kind_stack__${check}_mismatch")"
  if [[ -n "$mismatch" ]]; then
    echo "deployed $check mismatch: $mismatch" >&2
    exit 1
  fi
done
bootstrap_kind_stack__check_provenance
kind_stack_wait_api_ready "$SPACE_BOOTSTRAP_TIMEOUT" http://localhost:8080/healthz
kind_stack_wait_api_ready "$SPACE_BOOTSTRAP_TIMEOUT" http://localhost:8090/healthz
kind_stack_wait_api_ready "$SPACE_BOOTSTRAP_TIMEOUT" http://127.0.0.1:8333/healthz
if [[ "${SPACE_KIND_SKIP_UI:-}" != 1 ]]; then
  kind_stack_wait_api_ready "$SPACE_BOOTSTRAP_TIMEOUT" http://127.0.0.1:3000/healthz
fi
