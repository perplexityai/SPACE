"""Bazel-native Kind cluster fixture rule built on `hermeticbuild/rules_systemtest`."""

load("@rules_systemtest//systemtest:defs.bzl", "systemtest_fixture_rule")

def with_kind_rust_build_env(base_env):
    """Returns a configurable env dict setting SPACE_KIND_RUST_BUILD from //bazel/core:kind_test_hooks."""
    return select({
        "//bazel/core:kind_test_hooks_enabled": dict(base_env, SPACE_KIND_RUST_BUILD = "test-hooks"),
        "//conditions:default": dict(base_env, SPACE_KIND_RUST_BUILD = "release"),
    })

kind_cluster = systemtest_fixture_rule(
    impl_id = "//bazel/systemtest:kind_cluster",
    inputs = {
        "cluster_name": "string",
        "substrate": "string",
        "rust_build": "string",
        "storage_credentials": "string",
        "telemetry_mode": "string",
        "observability_layout": "string",
        "images_manifest": "file",
    },
)
