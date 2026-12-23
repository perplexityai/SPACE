#!/usr/bin/env bash
set -euo pipefail

startup=()
while [[ $# -gt 0 && "$1" == -* ]]; do
  startup+=("$1")
  shift
done
[[ $# -gt 0 ]] || exec "${BAZEL_REAL:?}" "${startup[@]}"
command=$1
shift

common_flags=(
  # Fail when MODULE.bazel.lock is stale instead of rewriting it. A rewrite
  # mid-job marks the checkout dirty, so a later stamped invocation in the
  # same job builds different bytes than an earlier one already referenced.
  # Refresh the lock with `bazel mod deps --lockfile_mode=update`.
  "--lockfile_mode=error"
  # Gazelle's go_deps fetches each Go module with `go mod download`, outside
  # Bazel's downloader and its caches. With Go's default proxy list a proxy
  # outage or timeout fails the fetch; `|` falls through to the module's own
  # repository on any proxy error. Bazel still checks every module against
  # the sum pinned in go.sum.
  "--repo_env=GOPROXY=https://proxy.golang.org|direct"
)
# Bazel 9 caches only reproducible repository rules in --repo_contents_cache;
# always pass it explicitly so disabling repo-cache cannot fall back to
# $BAZEL_REPOSITORY_CACHE/contents or leak stale host paths across agents.
if [[ "$(cat "${GITHUB_WORKSPACE:?}/.bazelversion")" == 9.* ]]; then
  common_flags+=("--repo_contents_cache=${BAZEL_REPO_CONTENTS_CACHE:-}")
fi
# Pass the content-addressed --repository_cache when configured so Bzlmod
# registry files and fetched source/.deb archives hit locally. Disable
# URL-list canonical IDs so a URL-only change (e.g. a mirror switch) still hits
# the cached archive by sha256.
if [[ -n "${BAZEL_REPOSITORY_CACHE:-}" ]]; then
  common_flags+=(
    "--repository_cache=${BAZEL_REPOSITORY_CACHE}"
    "--repo_env=BAZEL_HTTP_RULES_URLS_AS_DEFAULT_CANONICAL_ID=0"
  )
fi

case "$command" in
  # `mod` evaluates every module extension, so without the same cache flags as
  # `query` it re-downloads registry files and archives into Bazel's default
  # (empty on CI) repository cache instead of the restored one.
  query|mod)
    exec "${BAZEL_REAL:?}" "${startup[@]}" "$command" "${common_flags[@]}" "$@"
    ;;
  build|test|run|coverage|fetch|aquery|cquery)
    if [[ -z "${BB_RO_KEY:-}" ]]; then
      echo "::warning::BB_RO_KEY is unset; running Bazel locally without BuildBuddy RBE/cache." >&2
      exec "${BAZEL_REAL:?}" "${startup[@]}" "$command" "${common_flags[@]}" "$@"
    fi
    key=$BB_RO_KEY
    upload=--noremote_upload_local_results
    # Downstream shadow test jobs that execute host-local tests (service-backed
    # and privileged Rust suites) run without the gated `ci` environment's
    # BB_RW_KEY secret and never upload local test results; BB_READ_ONLY=1 lets
    # them read RBE-cached build outputs via BB_RO_KEY without weakening the
    # main-branch writer-key requirement for the primary build job.
    if [[ "${BB_READ_ONLY:-}" != "1" &&
          "${GITHUB_EVENT_NAME:-}" == push && "${GITHUB_REF:-}" == refs/heads/main &&
          "${GITHUB_REPOSITORY:-}" == perplexityai/SPACE &&
          "$(git -C "${GITHUB_WORKSPACE:?}" rev-parse HEAD)" == "${GITHUB_SHA:-}" ]]; then
      : "${BB_RW_KEY:?Main CI requires the BuildBuddy writer key BB_RW_KEY}"
      key=$BB_RW_KEY
      upload=--remote_upload_local_results
    fi
    metadata_flags=(
      "--build_metadata=COMMIT_SHA=${GITHUB_SHA:?}"
      "--build_metadata=CI_RUN_ID=${GITHUB_RUN_ID:?}-${GITHUB_RUN_ATTEMPT:?}"
    )
    if [[ -n "${SPACE_RUNNER_FINGERPRINT:-}" ]]; then
      metadata_flags+=("--build_metadata=RUNNER_FINGERPRINT=${SPACE_RUNNER_FINGERPRINT}")
    fi
    if [[ -n "${ImageVersion:-}" ]]; then
      metadata_flags+=("--build_metadata=RUNNER_IMAGE_VERSION=${ImageVersion}")
    fi
    exec "${BAZEL_REAL:?}" "${startup[@]}" "$command" --config=bb-workflow \
      "--remote_header=x-buildbuddy-api-key=$key" \
      "--bes_header=x-buildbuddy-api-key=$key" \
      "${common_flags[@]}" "$upload" \
      "${metadata_flags[@]}" "$@"
    ;;
  *) exec "${BAZEL_REAL:?}" "${startup[@]}" "$command" "$@" ;;
esac
