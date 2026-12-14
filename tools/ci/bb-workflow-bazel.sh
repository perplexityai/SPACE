#!/usr/bin/env bash
set -euo pipefail

# BuildBuddy Workflows wrapper around `bazel` that always enables
# `--config=bb-workflow` and isolates non-default-branch runs (pull requests
# including fork PRs, merge-queue branches, and manual dispatches) into a
# separate remote cache instance (`--config=bb-workflow-pr`) so untrusted or
# pre-merge executions cannot populate the default branch's remote cache.
#
# Also guards snapshot-resumed BuildBuddy Workflow runners against running out
# of disk: Bazel's workspace and repository caches do not have LRU eviction, so
# we proactively run `bazel clean` above BB_DISK_CLEAN_PCT (default 75%) and
# rotate repository + workspace caches above BB_DISK_ROTATE_PCT (default 80%).

bazel_bin="${BB_BAZEL_BIN:-bazel}"

startup=()
while [[ $# -gt 0 && "$1" == -* ]]; do
  startup+=("$1")
  shift
done
[[ $# -gt 0 ]] || exec "$bazel_bin" "${startup[@]}"
command=$1
shift

disk_used_pct() {
  local target="$1"
  local pct
  pct="$(df -P "$target" 2>/dev/null | awk 'NR==2 { gsub(/%/, "", $5); print $5 }')"
  if [[ "$pct" =~ ^[0-9]+$ ]]; then
    printf '%s\n' "$pct"
  fi
}

same_filesystem() {
  local path_a="$1"
  local path_b="$2"
  local dev_a dev_b
  dev_a="$(stat -c '%d' "$path_a" 2>/dev/null || true)"
  dev_b="$(stat -c '%d' "$path_b" 2>/dev/null || true)"
  [[ -n "$dev_a" && "$dev_a" == "$dev_b" ]]
}

guard_runner_disk() {
  local clean_pct="${BB_DISK_CLEAN_PCT:-75}"
  local rotate_pct="${BB_DISK_ROTATE_PCT:-80}"
  if ! [[ "$clean_pct" =~ ^[0-9]+$ && "$rotate_pct" =~ ^[0-9]+$ ]]; then
    echo "[bb-workflow-disk-guard] Invalid watermark(s) clean=${clean_pct} rotate=${rotate_pct}; skipping disk guard." >&2
    return 0
  fi

  local cache_root="${BB_BAZEL_CACHE_ROOT:-${XDG_CACHE_HOME:-${HOME}/.cache}/bazel}"
  local probe_path="/"
  if [[ -d "$cache_root" ]]; then
    probe_path="$cache_root"
  elif [[ -d "${HOME:-}" ]]; then
    probe_path="$HOME"
  fi

  local used_pct
  used_pct="$(disk_used_pct "$probe_path")"
  if [[ -z "$used_pct" ]]; then
    return 0
  fi

  if (( used_pct < clean_pct )); then
    echo "[bb-workflow-disk-guard] Disk ${used_pct}% full (< ${clean_pct}%); keeping warm caches." >&2
    return 0
  fi

  echo "[bb-workflow-disk-guard] Disk ${used_pct}% full (>= ${clean_pct}%); running bazel clean..." >&2
  "$bazel_bin" "${startup[@]}" clean >&2 || true

  used_pct="$(disk_used_pct "$probe_path")"
  if [[ -z "$used_pct" ]] || (( used_pct < rotate_pct )); then
    echo "[bb-workflow-disk-guard] Disk now ${used_pct:-unknown}% full after bazel clean." >&2
    return 0
  fi

  echo "[bb-workflow-disk-guard] Disk still ${used_pct}% full (>= ${rotate_pct}%); rotating repository and workspace caches..." >&2
  local output_user_root
  output_user_root="$("$bazel_bin" "${startup[@]}" info output_user_root 2>/dev/null || true)"
  if [[ -z "$output_user_root" ]]; then
    output_user_root="${cache_root}/_bazel_${USER:-$(id -un)}"
  fi

  local repo_cache_paths=()
  if [[ -d "${output_user_root}/cache/repos" ]]; then
    repo_cache_paths+=("${output_user_root}/cache/repos")
  fi
  local configured_repo_cache
  configured_repo_cache="$("$bazel_bin" "${startup[@]}" info repository_cache 2>/dev/null || true)"
  if [[ -n "$configured_repo_cache" && "$configured_repo_cache" != "/" && "$configured_repo_cache" != "${HOME:-}" && -d "$configured_repo_cache" ]]; then
    repo_cache_paths+=("$configured_repo_cache")
  fi
  if (( ${#repo_cache_paths[@]} > 0 )); then
    local path
    for path in "${repo_cache_paths[@]}"; do
      if same_filesystem "$path" "$probe_path"; then
        rm -rf "$path" || true
      fi
    done
  fi
  "$bazel_bin" "${startup[@]}" clean --expunge >&2 || true

  used_pct="$(disk_used_pct "$probe_path")"
  echo "[bb-workflow-disk-guard] Disk now ${used_pct:-unknown}% full after cache rotation." >&2
}

case "$command" in
  build|test|run|coverage|fetch|aquery|cquery)
    case "$command" in
      build|test|run|coverage|fetch)
        guard_runner_disk
        ;;
    esac
    default_branch="${GIT_REPO_DEFAULT_BRANCH:-main}"
    isolation_flags=()
    if [[ "${BUILDBUDDY_TRIGGER_EVENT:-}" != "push" ||
          "${GIT_BRANCH:-}" != "${default_branch}" ||
          ( -n "${GIT_PR_NUMBER:-}" && "${GIT_PR_NUMBER}" != "0" ) ]]; then
      isolation_flags+=(--config=bb-workflow-pr)
    fi
    exec "$bazel_bin" "${startup[@]}" "$command" --config=bb-workflow "${isolation_flags[@]}" "$@"
    ;;
  *)
    exec "$bazel_bin" "${startup[@]}" "$command" "$@"
    ;;
esac
