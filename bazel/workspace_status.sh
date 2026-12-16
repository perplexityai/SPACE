#!/usr/bin/env bash
# Emit workspace status keys for deployable release builds (--config=release).
set -euo pipefail

git_sha="$(git rev-parse HEAD 2>/dev/null || echo unknown)"
if [ "${git_sha}" != "unknown" ] && [ -n "$(git status --porcelain --untracked-files=no 2>/dev/null || true)" ]; then
    git_sha="${git_sha}-dirty"
fi
build_time="$(TZ=UTC git show -s --format=%cd --date=format-local:%Y-%m-%dT%H:%M:%SZ HEAD 2>/dev/null || echo unknown)"
printf 'STABLE_GIT_SHA %s\n' "${git_sha}"
printf 'STABLE_BUILD_TIME %s\n' "${build_time}"
