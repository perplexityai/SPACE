#!/usr/bin/env bash
set -euo pipefail

# BuildBuddy Workflows wrapper around `bazel` that always enables
# `--config=bb-workflow` and isolates non-default-branch runs (pull requests
# including fork PRs, merge-queue branches, and manual dispatches) into a
# separate remote cache instance (`--config=bb-workflow-pr`) so untrusted or
# pre-merge executions cannot populate the default branch's remote cache.

startup=()
while [[ $# -gt 0 && "$1" == -* ]]; do
  startup+=("$1")
  shift
done
[[ $# -gt 0 ]] || exec bazel "${startup[@]}"
command=$1
shift

case "$command" in
  build|test|run|coverage|fetch|aquery|cquery)
    default_branch="${GIT_REPO_DEFAULT_BRANCH:-main}"
    isolation_flags=()
    if [[ "${BUILDBUDDY_TRIGGER_EVENT:-}" != "push" ||
          "${GIT_BRANCH:-}" != "${default_branch}" ||
          ( -n "${GIT_PR_NUMBER:-}" && "${GIT_PR_NUMBER}" != "0" ) ]]; then
      isolation_flags+=(--config=bb-workflow-pr)
    fi
    exec bazel "${startup[@]}" "$command" --config=bb-workflow "${isolation_flags[@]}" "$@"
    ;;
  *)
    exec bazel "${startup[@]}" "$command" "$@"
    ;;
esac
