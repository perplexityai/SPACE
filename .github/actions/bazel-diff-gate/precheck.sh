#!/usr/bin/env bash
set -euo pipefail

# Parse GATE_GROUPS (newline-separated "group_name=pat1,pat2,...") into an array of group names.
mapfile -t group_lines < <(printf '%s\n' "${GATE_GROUPS:-}" | sed '/^[[:space:]]*$/d')
group_names=()
for line in "${group_lines[@]}"; do
  name="${line%%=*}"
  name="${name//[[:space:]]/}"
  if [[ -n "${name}" ]]; then
    group_names+=("${name}")
  fi
done

build_all_true_json() {
  local json="{"
  local sep=""
  local name
  for name in "${group_names[@]}"; do
    json+="${sep}\"${name}\":\"true\""
    sep=","
  done
  json+="}"
  printf '%s' "${json}"
}

emit_fail_open() {
  local reason="$1"
  local groups_json
  groups_json="$(build_all_true_json)"
  echo "bazel-diff precheck: fail-open -> ${reason}"
  {
    echo "skip_diff=true"
    echo "should_run=true"
    echo "groups_json=${groups_json}"
    echo "reason=${reason}"
    echo "base_sha="
  } >> "${GITHUB_OUTPUT:?}"
  exit 0
}

if [[ "${GITHUB_EVENT_NAME:-}" != "pull_request" ]]; then
  emit_fail_open "non-pull_request event (${GITHUB_EVENT_NAME:-unknown})"
fi

base_sha=""
diff_range=""
base_parent=""
head_parent=""
extra_parents=""
if read -r base_parent head_parent extra_parents < <(git show -s --format=%P HEAD 2>/dev/null || true); then
  if [[ -n "${base_parent}" && -n "${head_parent}" && -z "${extra_parents}" ]]; then
    use_synthetic_base="true"
    if [[ -n "${PR_HEAD_SHA:-}" ]]; then
      resolved_pr_head="$(git rev-parse --verify "${PR_HEAD_SHA}^{commit}" 2>/dev/null || true)"
      if [[ -z "${resolved_pr_head}" || "${head_parent}" != "${resolved_pr_head}" ]]; then
        use_synthetic_base="false"
      fi
    fi
    if [[ "${use_synthetic_base}" == "true" ]]; then
      base_sha="${base_parent}"
      diff_range="${base_sha}..HEAD"
    fi
  fi
fi

if [[ -z "${base_sha}" ]]; then
  base_sha="${PR_BASE_SHA:-}"
  diff_range="${base_sha}...HEAD"
fi

if [[ -z "${base_sha}" ]]; then
  emit_fail_open "missing pull_request base SHA"
fi

if ! git cat-file -e "${base_sha}^{commit}" 2>/dev/null; then
  emit_fail_open "base commit ${base_sha} unavailable in local git history"
fi

if ! diff_output="$(git diff --no-renames --name-only "${diff_range}" 2>/dev/null)"; then
  emit_fail_open "git diff against ${base_sha} failed"
fi

changed_files=()
if [[ -n "${diff_output}" ]]; then
  mapfile -t changed_files <<< "${diff_output}"
fi

fail_open_patterns=(
  ".github/workflows/bazel-*.yml"
  ".github/actions/bazel-diff-gate/*"
  ".github/actions/setup-buildbuddy/*"
  ".bazelrc"
  "tools/buildbuddy.bazelrc"
  "tools/ci/bazel.sh"
  ".bazelversion"
  "MODULE.bazel"
  "MODULE.bazel.lock"
)

if [[ -n "${EXTRA_FAIL_OPEN_PATHS:-}" ]]; then
  while IFS= read -r extra_pat; do
    extra_pat="${extra_pat#"${extra_pat%%[![:space:]]*}"}"
    extra_pat="${extra_pat%"${extra_pat##*[![:space:]]}"}"
    if [[ -n "${extra_pat}" ]]; then
      fail_open_patterns+=("${extra_pat}")
    fi
  done <<< "${EXTRA_FAIL_OPEN_PATHS}"
fi

for path in "${changed_files[@]}"; do
  for pat in "${fail_open_patterns[@]}"; do
    # shellcheck disable=SC2053 # Intentional glob matching against workflow/config patterns.
    if [[ "${path}" == ${pat} ]]; then
      emit_fail_open "global config or workflow file changed (${path})"
    fi
  done
done

echo "bazel-diff precheck: running target-graph diff against ${base_sha} (${#changed_files[@]} changed files)"
{
  echo "skip_diff=false"
  echo "should_run="
  echo "groups_json="
  echo "reason=running bazel-diff"
  echo "base_sha=${base_sha}"
} >> "${GITHUB_OUTPUT:?}"
