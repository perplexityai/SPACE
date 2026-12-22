"""Bazel-native Kind cluster fixture rule built on `hermeticbuild/rules_systemtest`."""

load("@rules_systemtest//systemtest:defs.bzl", "systemtest_fixture_rule")

# The plugin hands these to bring-up (`infra/space/kind/scripts/up.sh`) and
# reports cluster_name, substrate, storage_credentials and telemetry_mode back
# to the test through the `space.kind.cluster` output. The Rust build mode is
# not an input: it is read from `images_manifest`, which was built in it.
kind_cluster = systemtest_fixture_rule(
    impl_id = "//bazel/systemtest:kind_cluster",
    inputs = {
        "cluster_name": "string",
        "substrate": "string",
        "storage_credentials": "string",
        "telemetry_mode": "string",
        "observability_layout": "string",
        # SPACE_KIND_API_MAX_SURGE, SPACE_KIND_NODECTL_POLL_INTERVAL_SECS,
        # SPACE_KIND_SKIP_UI and SPACE_CI_IMAGE_MIRROR for up.sh; empty keeps
        # its default.
        "api_max_surge": "string",
        "nodectl_poll_interval_secs": "string",
        "skip_ui": "string",
        "ci_image_mirror": "string",
        "images_manifest": "file",
    },
)
