#!/usr/bin/env bash
set -euo pipefail

ACTION_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORKSPACE="${GITHUB_WORKSPACE:-$PWD}"
SEED_FILEPATHS="${SEED_FILEPATHS:-${ACTION_DIR}/seed-filepaths.txt}"
BASE_SHA="${BASE_SHA:-}"
BASE_CACHE_HIT="${BASE_CACHE_HIT:-false}"
BASE_HASHES_PATH="${BASE_HASHES_PATH:-${RUNNER_TEMP:-/tmp}/bazel-diff-cache/base_pg.json}"
# Cache key the seed was restored from; its last "-" field is the commit it hashes.
SEED_KEY="${SEED_KEY:-}"

# Impacted when a Bazel workflow, a shared action or the Bazel launcher changes
# (see //:bazel_ci_config). Those files decide how every lane runs, so the target
# opens every group; it is matched like any other pattern, from the target diff.
CI_CONFIG_TARGET="//:bazel_ci_config"

# Files Bazel reads while resolving external repositories that are neither
# targets nor named by a module file, so `--partialGraph` cannot tell from the
# tree that they change the graph. A feature enabled in a workspace member's
# Cargo.toml changes the crates that member's dependents build against. A change
# to one of these makes Bazel recompute the graph instead of deriving it.
REBUILD_PATTERNS="Cargo.toml,.cargo/config.toml,pnpm-workspace.yaml"

mapfile -t group_lines < <(printf '%s\n' "${GATE_GROUPS:-}" | sed '/^[[:space:]]*$/d')
group_names=()
declare -A group_patterns=()
for line in "${group_lines[@]}"; do
  name="${line%%=*}"
  pats="${line#*=}"
  name="${name//[[:space:]]/}"
  if [[ -n "${name}" ]]; then
    group_names+=("${name}")
    group_patterns["${name}"]="${pats}"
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
  echo "::warning::bazel-diff gate failing open: ${reason}"
  {
    echo "should_run=true"
    echo "groups_json=${groups_json}"
    echo "reason=fail-open: ${reason}"
  } >> "${GITHUB_OUTPUT:?}"
  exit 0
}

# bazel-diff classifies the seed by diffing its recorded workspace tree against
# the base tree. A seed saved for an earlier base of this pull request (a parent
# branch tip that was since force-pushed) is in the cache but not in the clone,
# and the diff then fails with "bad object". The commit is still fetchable by
# SHA, and its trees are all the diff reads (--raw, no renames), so fetch them
# without blobs. Return non-zero when the seed cannot be classified.
seed_commit_available() {
  local sha="$1"
  if [[ ! "${sha}" =~ ^[0-9a-f]{40}$ ]]; then
    return 1
  fi
  if git -C "${WORKSPACE}" cat-file -e "${sha}^{tree}" 2>/dev/null; then
    return 0
  fi
  echo "bazel-diff gate: seed commit ${sha} is not in the clone; fetching its trees"
  if ! timeout 120 git -C "${WORKSPACE}" -c protocol.version=2 fetch --quiet --no-tags \
    --no-write-fetch-head --depth=1 --filter=blob:none origin "${sha}"; then
    return 1
  fi
  git -C "${WORKSPACE}" cat-file -e "${sha}^{tree}" 2>/dev/null
}

WORK_DIR="$(mktemp -d "${RUNNER_TEMP:-/tmp}/bazel-diff-gate.XXXXXX")"
BASE_WT=""
cleanup() {
  if [[ -n "${BASE_WT}" && -d "${BASE_WT}" ]]; then
    git -C "${WORKSPACE}" worktree remove --force "${BASE_WT}" >/dev/null 2>&1 || true
  fi
  rm -rf "${WORK_DIR}"
}
trap cleanup EXIT

if [[ -z "${BASE_SHA}" ]]; then
  emit_fail_open "BASE_SHA is empty"
fi

if ! BAZEL_DIFF_BIN="$("${ACTION_DIR}/install-bazel-diff.sh")"; then
  emit_fail_open "failed to install or verify bazel-diff binary"
fi

effective_base_hashes=""
if [[ "${BASE_CACHE_HIT}" == "true" && -s "${BASE_HASHES_PATH}" ]]; then
  echo "bazel-diff gate: exact cache hit for base ${BASE_SHA}"
  effective_base_hashes="${BASE_HASHES_PATH}"
else
  echo "bazel-diff gate: cache miss for base ${BASE_SHA}; computing base hashes in temporary git worktree"
  BASE_WT="${WORK_DIR}/base-wt"
  if ! git -C "${WORKSPACE}" worktree add --detach "${BASE_WT}" "${BASE_SHA}" >/dev/null 2>&1; then
    emit_fail_open "failed to create git worktree for base commit ${BASE_SHA}"
  fi
  base_args=(
    generate-hashes
    --workspacePath "${BASE_WT}"
    --partialGraph
    --partialGraphRebuildPattern "${REBUILD_PATTERNS}"
    -s "${SEED_FILEPATHS}"
  )
  # If restore-keys provided a nearby base hash file, seed --baseHashes so
  # --partialGraph can still take the fast path when only source files changed.
  if [[ -s "${BASE_HASHES_PATH}" ]]; then
    seed_sha="${SEED_KEY##*-}"
    if seed_commit_available "${seed_sha}"; then
      echo "bazel-diff gate: seeding base worktree generation with hashes for ${seed_sha}"
      base_args+=(--baseHashes "${BASE_HASHES_PATH}")
    else
      echo "::notice::bazel-diff gate: seed ${SEED_KEY:-<unknown key>} has no fetchable commit; generating base hashes unseeded"
    fi
  fi
  base_args+=("${WORK_DIR}/base_exact.json")
  if ! "${BAZEL_DIFF_BIN}" "${base_args[@]}"; then
    emit_fail_open "bazel-diff generate-hashes failed for base commit ${BASE_SHA}"
  fi
  effective_base_hashes="${WORK_DIR}/base_exact.json"
fi

echo "bazel-diff gate: generating head hashes with --partialGraph"
if ! "${BAZEL_DIFF_BIN}" generate-hashes \
  --workspacePath "${WORKSPACE}" \
  --partialGraph \
  --partialGraphRebuildPattern "${REBUILD_PATTERNS}" \
  --baseHashes "${effective_base_hashes}" \
  -s "${SEED_FILEPATHS}" \
  "${WORK_DIR}/head_pg.json"; then
  emit_fail_open "bazel-diff generate-hashes failed for HEAD"
fi

echo "bazel-diff gate: computing impacted targets"
if ! "${BAZEL_DIFF_BIN}" get-impacted-targets \
  --workspacePath "${WORKSPACE}" \
  --startingHashes "${effective_base_hashes}" \
  --finalHashes "${WORK_DIR}/head_pg.json" \
  -o "${WORK_DIR}/impacted.txt"; then
  emit_fail_open "bazel-diff get-impacted-targets failed"
fi

if [[ ! -f "${WORK_DIR}/impacted.txt" ]]; then
  emit_fail_open "bazel-diff did not produce impacted.txt"
fi

impacted_count="$(wc -l < "${WORK_DIR}/impacted.txt" | tr -d ' ')"
echo "bazel-diff gate: ${impacted_count} impacted targets total"

should_run="false"
groups_json="{"
sep=""
summary_lines=()

for name in "${group_names[@]}"; do
  IFS=',' read -r -a pats <<< "${group_patterns[${name}]}"
  pats+=("${CI_CONFIG_TARGET}")
  matched_target=""
  while IFS= read -r raw_target; do
    # Normalize Bazel 8/9 canonical root repo prefix ("@@//pkg:target" -> "//pkg:target").
    target="${raw_target#@@}"
    [[ -n "${target}" ]] || continue
    for pat in "${pats[@]}"; do
      pat="${pat#"${pat%%[![:space:]]*}"}"
      pat="${pat%"${pat##*[![:space:]]}"}"
      [[ -n "${pat}" ]] || continue
      # shellcheck disable=SC2053 # Intentional glob matching against Bazel target patterns.
      if [[ "${target}" == ${pat} ]]; then
        matched_target="${target}"
        break 2
      fi
    done
  done < "${WORK_DIR}/impacted.txt"

  if [[ -n "${matched_target}" ]]; then
    val="true"
    should_run="true"
    summary_lines+=("- \`${name}\`: **run** (matched \`${matched_target}\`)")
    echo "bazel-diff gate: ${name}=true (matched ${matched_target})"
  else
    val="false"
    summary_lines+=("- \`${name}\`: **skip** (no matching targets in ${impacted_count} impacted targets)")
    echo "bazel-diff gate: ${name}=false (0 matches)"
  fi
  groups_json+="${sep}\"${name}\":\"${val}\""
  sep=","
done
groups_json+="}"

if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
  {
    echo "### Bazel diff gate"
    echo ""
    printf '%s\n' "${summary_lines[@]}"
  } >> "${GITHUB_STEP_SUMMARY}"
fi

# Hand the base hashes computed on a cache miss to the save step, only after
# the whole evaluation succeeded with them. The file replaces the restored seed
# at the cached path, so the saved entry holds hashes for exactly BASE_SHA.
save_base="false"
if [[ "${effective_base_hashes}" == "${WORK_DIR}/base_exact.json" ]]; then
  if mkdir -p "$(dirname "${BASE_HASHES_PATH}")" \
    && cp "${effective_base_hashes}" "${BASE_HASHES_PATH}.tmp" \
    && mv -f "${BASE_HASHES_PATH}.tmp" "${BASE_HASHES_PATH}"; then
    save_base="true"
  else
    echo "::warning::bazel-diff gate: could not stage computed base hashes for caching"
  fi
fi

{
  echo "should_run=${should_run}"
  echo "groups_json=${groups_json}"
  echo "reason=evaluated ${impacted_count} impacted targets"
  echo "save_base=${save_base}"
} >> "${GITHUB_OUTPUT:?}"
