"""SPACE workspace version, loadable by downstream Bzlmod consumers."""

# Matches [workspace.package].version in Cargo.toml and version in MODULE.bazel.
# //bazel/seed/tests:build_seed_rootfs_test fails if this drifts from Cargo.toml.
WORKSPACE_VERSION = "0.8.3"
