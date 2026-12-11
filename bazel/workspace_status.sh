#!/usr/bin/env bash
# Emit workspace status keys for deployable release builds (--config=release).
set -euo pipefail

git_sha="$(git rev-parse HEAD 2>/dev/null || echo unknown)"
build_time="$(TZ=UTC git show -s --format=%cd --date=format-local:%Y-%m-%dT%H:%M:%SZ HEAD 2>/dev/null || echo unknown)"
printf 'STABLE_GIT_SHA %s\n' "${git_sha}"
printf 'STABLE_BUILD_TIME %s\n' "${build_time}"
