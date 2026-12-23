#!/usr/bin/env bash
set -euo pipefail
base_dir="$(mktemp -d)"
trap 'rm -rf "${base_dir}"' EXIT

base_args=()
missing=()
base_copy() {
  local flag="$1"
  local path="$2"
  local out="${base_dir}/archcheck-base-${path}"
  if ! git cat-file -e "${base}:${path}" 2>/dev/null; then
    echo "archcheck: ${base} has no ${path}; comparing with an empty one"
    : >"${out}"
    base_args+=("--${flag}" "${out}")
  elif git show "${base}:${path}" >"${out}"; then
    echo "archcheck: comparing with ${path} from ${base}"
    base_args+=("--${flag}" "${out}")
  else
    missing+=("${path}")
  fi
}

case "${SPACE_ARCHCHECK_EVENT:-}" in
  pull_request) base_cmd=(bash ci/scripts/resolve-migration-base.sh pull_request "${PULL_REQUEST_HEAD}") ;;
  merge_group) base_cmd=(bash ci/scripts/resolve-migration-base.sh merge_group "${MERGE_GROUP_BASE}") ;;
  "") base_cmd=(git merge-base HEAD refs/remotes/origin/main) ;;
  *) echo "Unsupported archcheck event: ${SPACE_ARCHCHECK_EVENT}" >&2; exit 1 ;;
esac

list_renames() (
  diff_revisions=("${base}")
  if [[ -n "${SPACE_ARCHCHECK_EVENT:-}" ]]; then
    diff_revisions+=(HEAD)
  else
    # Archcheck sees the working tree, including destinations of plain mv.
    # Expose those paths to Git without staging anything in the user's index.
    cp "$(git rev-parse --git-path index)" "${base_dir}/index" || return 1
    export GIT_INDEX_FILE="${base_dir}/index"
    git add --intent-to-add -- . || return 1
  fi
  git diff -z --name-status --find-renames -l20000 --diff-filter=R "${diff_revisions[@]}"
)

if base="$("${base_cmd[@]}")"; then
  base_copy base-baseline architecture-baseline.toml
  if ((${#missing[@]} == 0)); then
    if list_renames >"${base_dir}/archcheck-renames" 2>"${base_dir}/archcheck-renames.stderr"; then
      cat "${base_dir}/archcheck-renames.stderr" >&2
      base_args+=(--renames "${base_dir}/archcheck-renames")
      if grep -q "rename detection was skipped" "${base_dir}/archcheck-renames.stderr"; then
        echo "::warning title=archcheck::git skipped rename detection since ${base} for too many files; no_new_entries counts an entry moved with its file as new."
      fi
    else
      cat "${base_dir}/archcheck-renames.stderr" >&2
      echo "::warning title=archcheck::Could not list the renames since ${base}; no_new_entries counts an entry moved with its file as new."
    fi
  fi
  base_copy base-architecture ARCHITECTURE.toml
else
  missing=(architecture-baseline.toml ARCHITECTURE.toml)
fi

for file in ${missing[@]+"${missing[@]}"}; do
  case "${file}" in
    architecture-baseline.toml) skipped="no_new_entries and no_raised_caps are skipped, and crate_names.no_new allows only the crates listed when it was added" ;;
    ARCHITECTURE.toml) skipped="crate_names.policy_changed, layers.policy_changed and the layers.placement check for new or changed unmoved entries are skipped, and a pattern_ratchet instance the base baseline has no table for counts as new" ;;
  esac
  echo "::warning title=archcheck::Could not read the base ${file}; ${skipped}."
done

bazel_flags=()
if [[ -n "${SPACE_ARCHCHECK_EVENT:-}" ]]; then
  mkdir -p bazel-profiles
  bazel_flags=(
    --experimental_profile_additional_tasks=remote_queue
    --experimental_profile_additional_tasks=remote_process_time
    --experimental_profile_additional_tasks=remote_download
    --experimental_profile_additional_tasks=remote_cache_check
    --profile=bazel-profiles/archcheck-base.profile.gz
    --config=ci
    --remote_download_outputs=toplevel
  )
fi

# Lefthook runs from the repository root. Keep the whole tree in scope even
# if the comparison inputs are unavailable.
echo "archcheck-base: //bazel:archcheck_runner --root ${PWD} ${base_args[*]:-}"
bazel run ${bazel_flags[@]+"${bazel_flags[@]}"} //bazel:archcheck_runner -- \
  --root "${PWD}" ${base_args[@]+"${base_args[@]}"}
