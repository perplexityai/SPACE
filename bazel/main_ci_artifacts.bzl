"""Single source of truth for Main CI bundle OCI images covered by Bazel.

Maps each feature in `.github/workflows/artifact-ci.yml`'s `bundle_images`
matrix to its Bazel OCI image target in `//docker`.
"""

MAIN_CI_BUNDLE_IMAGES = {
    "api": "api_image",
    "builder": "builder_bundle_image",
    "cluster-controller": "cluster_controller_image",
    "data-plane": "data_plane_image",
    "openshell-driver": "openshell_driver_image",
    "rollout-mng": "rollout_mng_image",
    "ui": "ui_image",
    "worker": "worker_image",
}

# Features of that matrix with no Bazel OCI image. Empty: every one has one.
MAIN_CI_NON_BAZEL_FEATURES = []

# Registry repository each Main CI bundle image is published to, under the
# registry host the publisher is given. Matches the legacy publisher's
# `repository_name_for_feature` (`ci/space-helm-release-images.json`, else
# `space/<feature>`); `//bazel:main_ci_image_push_plan_test` pins the two
# against each other.
MAIN_CI_BUNDLE_REPOSITORIES = {
    feature: "space/" + feature
    for feature in MAIN_CI_BUNDLE_IMAGES
}
