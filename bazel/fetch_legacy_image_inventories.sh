#!/usr/bin/env bash
# Download the legacy Main CI image inventories `artifact-ci.yml` records, for
# `//bazel:main_ci_image_parity`.
#
# Usage: fetch_legacy_image_inventories.sh <out-dir> <commit> <branch> <legacy-commit> <feature>...
#
# Takes the inventories of <commit> when a run built it (a `main` push, or a
# dispatch on a branch), else those of the newest run on <branch> (a branch
# whose packaging changes were dispatched), else of the newest `main` run.
# A non-empty <legacy-commit> (a full 40-character sha) takes the inventories
# of that commit only and fails when no unexpired run recorded them.
# Only runs that recorded every <feature> (`//bazel:main_ci_image_parity
# --list-features`) count. Writes <out-dir>/<feature>.json and prints
# `found`, `commit` and `run` lines for $GITHUB_OUTPUT; `found=false` when no
# run has inventories yet.
# Needs GH_TOKEN with `actions: read` and GITHUB_REPOSITORY.
set -euo pipefail

out_dir="$1"
commit="$2"
branch="$3"
required="$4"
if [[ -n "${required}" && ! "${required}" =~ ^[0-9a-f]{40}$ ]]; then
  echo "legacy commit must be a full 40-character lowercase sha: ${required}" >&2
  exit 1
fi
# Only a run that recorded every image counts: each inventory step may fail
# on its own without failing its job.
features=("${@:5}")
if [[ "${#features[@]}" -eq 0 ]]; then
  echo "no image features given" >&2
  exit 1
fi

# GitHub's API answers a share of requests with 502 or 504 under load. Retry
# only those, a bounded number of times; every other failure fails at once.
# `gh_retry <fresh-dir> gh-args...` empties <fresh-dir> (if given) before each
# attempt and prints stdout only from the attempt that succeeded.
gh_retry() {
  local fresh="$1" attempt out err
  shift
  out="$(mktemp)"
  err="$(mktemp)"
  for attempt in 1 2 3; do
    if [[ -n "${fresh}" ]]; then
      rm -rf "${fresh}"
      mkdir -p "${fresh}"
    fi
    if gh "$@" >"${out}" 2>"${err}"; then
      cat "${err}" >&2
      cat "${out}"
      rm -f "${out}" "${err}"
      return 0
    fi
    cat "${err}" >&2
    if [[ "${attempt}" -eq 3 ]] || ! grep -Eq '\(HTTP 50[234]\)' "${err}"; then
      rm -f "${out}" "${err}"
      return 1
    fi
    echo "retrying gh $1 after a GitHub 5xx (attempt ${attempt} of 3)" >&2
    sleep "$((attempt * 10))"
  done
}

# Fork pull request runs may upload artifacts of the same names; only runs of
# this repository's own branches count.
repo_id="$(gh_retry "" api "repos/${GITHUB_REPOSITORY}" --jq .id)"
listing="$(mktemp)"
for feature in "${features[@]}"; do
  gh_retry "" api --paginate \
    "repos/${GITHUB_REPOSITORY}/actions/artifacts?name=legacy-image-inventory-${feature}&per_page=100" \
    --jq '.artifacts[]' >>"${listing}"
done
artifacts="$(jq -s . "${listing}")"
rm -f "${listing}"
pick="$(jq -c --arg sha "${commit}" --arg branch "${branch}" --arg required "${required}" \
  --argjson count "${#features[@]}" --argjson repo "${repo_id}" '
  [.[] | select((.expired | not) and .workflow_run.head_repository_id == $repo)]
  | group_by(.workflow_run.id)
  | map({
      run: .[0].workflow_run.id,
      commit: .[0].workflow_run.head_sha,
      branch: .[0].workflow_run.head_branch,
      created: (map(.created_at) | max),
      complete: ((map(.name) | unique | length) == $count)
    })
  | sort_by(.created) | reverse
  | [.[] | select(.complete)] as $all
  | (if $required != "" then
       [$all[] | select(.commit == $required)]
     else
       [$all[] | select(.commit == $sha)]
       + [$all[] | select(.branch == $branch)]
       + [$all[] | select(.branch == "main")]
     end)
  | first // empty
  | {run, commit}' <<<"${artifacts}")"

if [[ -z "${pick}" ]]; then
  if [[ -n "${required}" ]]; then
    echo "no unexpired run recorded all ${#features[@]} legacy image inventories for commit ${required}" >&2
    exit 1
  fi
  echo "found=false"
  exit 0
fi

run_id="$(jq -r .run <<<"${pick}")"
legacy_commit="$(jq -r .commit <<<"${pick}")"
download="$(mktemp -d)"
gh_retry "${download}" run download "${run_id}" --repo "${GITHUB_REPOSITORY}" \
  --pattern 'legacy-image-inventory-*' --dir "${download}" >&2
mkdir -p "${out_dir}"
for dir in "${download}"/legacy-image-inventory-*; do
  feature="${dir##*/legacy-image-inventory-}"
  mv "${dir}/${feature}.json" "${out_dir}/${feature}.json"
done
rm -rf "${download}"

echo "found=true"
echo "commit=${legacy_commit}"
echo "run=${run_id}"
