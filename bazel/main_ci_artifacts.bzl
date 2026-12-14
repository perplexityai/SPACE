"""Single source of truth for Main CI bundle OCI images covered by Bazel.

Maps each non-UI feature in `.github/workflows/artifact-ci.yml`'s
`bundle_images` matrix to its Bazel OCI image target in `//docker`.
"""

MAIN_CI_BUNDLE_IMAGES = {
    "api": "api_image",
    "builder": "builder_bundle_image",
    "cluster-controller": "cluster_controller_image",
    "data-plane": "data_plane_image",
    "rollout-mng": "rollout_mng_image",
    "worker": "worker_image",
}

# Features intentionally outside non-UI Bazel OCI coverage (Node/Vite UI bundle).
MAIN_CI_NON_BAZEL_FEATURES = [
    "ui",
]
