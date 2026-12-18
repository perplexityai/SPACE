#!/usr/bin/env bash
# Assert that sbx-mgr's production dependency graph never enables
# `pplx-space-sbx-mgr-store/test-support` and only reaches `pplx-space-sqlite`
# and `rusqlite` through their allowlisted direct dependents.
set -euo pipefail

sbxmgr_assert_direct_dependents() {
  local package="$1"
  shift
  local feature_args=()
  while [[ "$1" != "--" ]]; do
    feature_args+=("$1")
    shift
  done
  shift
  local allowed=" $* "
  local graph dependent
  local unexpected=()
  graph="$(cargo tree --locked -p pplx-space-sbx-mgr -p pplx-space-sbx-mgr-svc \
    "${feature_args[@]}" -e normal -i "${package}" --depth 1 --prefix none)"
  while read -r dependent; do
    if [[ "${allowed}" != *" ${dependent} "* ]]; then
      unexpected+=("${dependent}")
    fi
  done < <(awk 'NR > 1 { print $1 }' <<<"${graph}" | sort -u)
  if [[ "${#unexpected[@]}" -gt 0 ]]; then
    echo "${package} enters sbx-mgr's production graph (${feature_args[*]:-no features}) through ${unexpected[*]}; only $* may depend on it" >&2
    return 1
  fi
}

sbxmgr_feature_sets=(
  ""
  "pplx-space-sbx-mgr-svc/otel,pplx-space-sbx-mgr-svc/datadog"
  "pplx-space-sbx-mgr-svc/otel,pplx-space-sbx-mgr-svc/datadog,pplx-space-sbx-mgr-svc/test-hooks"
)

for sbxmgr_features in "${sbxmgr_feature_sets[@]}"; do
  sbxmgr_feature_args=()
  if [[ -n "${sbxmgr_features}" ]]; then
    sbxmgr_feature_args=(--features "${sbxmgr_features}")
  fi
  echo "Checking sbx-mgr production graph (features: ${sbxmgr_features:-none})"
  sbxmgr_graph="$(cargo tree --locked \
    -p pplx-space-sbx-mgr -p pplx-space-sbx-mgr-svc \
    -p pplx-space-db-migrate -p pplx-space-db-migrator \
    "${sbxmgr_feature_args[@]}" \
    -e normal,features --prefix none)"
  if grep -q '^pplx-space-sbx-mgr-store feature "test-support"' <<<"${sbxmgr_graph}"; then
    echo "sbx-mgr's production graph (features: ${sbxmgr_features:-none}) must not enable the store's test-support" >&2
    exit 1
  fi
  sbxmgr_assert_direct_dependents pplx-space-sqlite "${sbxmgr_feature_args[@]}" -- \
    pplx-space-sbx-mgr-store
  sbxmgr_assert_direct_dependents rusqlite "${sbxmgr_feature_args[@]}" -- \
    pplx-space-sbx-mgr-store pplx-space-sqlite pplx-space-common-jobs pplx-space-sql-codec
done

echo "sbx-mgr production dependency graph checks passed."
