#!/usr/bin/env bash
set -euo pipefail

# Picks the commit bazel-diff compares HEAD against. Which lanes run is decided
# only by the target diff in run-gate.sh; no changed-path list is consulted here.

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

# A pull_request checkout is GitHub's merge commit: its first parent is the base
# branch tip the pull request was merged into and its second parent is the pull
# request head. Use the first parent when the second matches the head GitHub
# reported, otherwise the base SHA from the event.
base_sha=""
base_parent=""
head_parent=""
extra_parents=""
if read -r base_parent head_parent extra_parents < <(git show -s --format=%P HEAD 2>/dev/null || true); then
  if [[ -n "${base_parent}" && -n "${head_parent}" && -z "${extra_parents}" ]]; then
    base_sha="${base_parent}"
    if [[ -n "${PR_HEAD_SHA:-}" ]]; then
      resolved_pr_head="$(git rev-parse --verify "${PR_HEAD_SHA}^{commit}" 2>/dev/null || true)"
      if [[ -z "${resolved_pr_head}" || "${head_parent}" != "${resolved_pr_head}" ]]; then
        base_sha=""
      fi
    fi
  fi
fi

if [[ -z "${base_sha}" ]]; then
  base_sha="${PR_BASE_SHA:-}"
fi

if [[ -z "${base_sha}" ]]; then
  emit_fail_open "missing pull_request base SHA"
fi

# The checkout holds the merge commit and its two parents. A base taken from
# the event instead (see above) may be outside it; fetch that one commit with
# its files, since the base worktree checks it out.
if ! git cat-file -e "${base_sha}^{commit}" 2>/dev/null; then
  echo "bazel-diff precheck: base commit ${base_sha} is not in the clone; fetching it"
  timeout 120 git -c protocol.version=2 fetch --quiet --no-tags --no-write-fetch-head \
    --depth=1 origin "${base_sha}" || true
fi

if ! git cat-file -e "${base_sha}^{commit}" 2>/dev/null; then
  emit_fail_open "base commit ${base_sha} unavailable in local git history"
fi

echo "bazel-diff precheck: running target-graph diff against ${base_sha}"
{
  echo "skip_diff=false"
  echo "should_run="
  echo "groups_json="
  echo "reason=running bazel-diff"
  echo "base_sha=${base_sha}"
} >> "${GITHUB_OUTPUT:?}"
