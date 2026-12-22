"""SPACE workspace version, loadable by downstream Bzlmod consumers."""

# Single source of truth for the workspace version. Bazel targets load it;
# Cargo.toml, MODULE.bazel and the Cargo lockfiles are regenerated from it by
# `bazel run //bazel/version:sync_workspace_version` (`-- --set X.Y.Z` to bump),
# and //bazel/version:sync_workspace_version_test fails on drift.
WORKSPACE_VERSION = "0.8.3"
