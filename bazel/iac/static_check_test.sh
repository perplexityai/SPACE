#!/usr/bin/env bash
# Checks that static_check.sh's no-provider-backend guard rejects provider and
# backend blocks, with or without a space before the label, and accepts a
# module that only mentions them mid-line.
set -euo pipefail

check=bazel/iac/static_check.sh
fixtures=bazel/iac/testdata

"${check}" no-provider-backend "${fixtures}/clean"
for bad in provider_no_space backend_nested; do
  if "${check}" no-provider-backend "${fixtures}/${bad}"; then
    echo "static_check_test: ${bad} passed the provider/backend guard" >&2
    exit 1
  fi
done
echo "static_check_test: passed"
