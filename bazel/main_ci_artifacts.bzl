"""Bundle image targets shared by Main CI verification and publication."""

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

# Symbolic macros receive visibility even when they create no targets.
# buildifier: disable=unused-variable
def _verify_main_ci_artifacts_impl(name, visibility, prefix, images):
    package = native.package_name()
    expected = {prefix + feature: ":" + image for feature, image in images.items()}
    if not expected:
        fail("{}: expected at least one image to publish in {}/BUILD.bazel".format(name, package))

    # Main enumerates every rule with this prefix, not just oci_push rules.
    rules = native.existing_rules()
    for target in sorted(rules):
        if target.startswith(prefix) and target not in expected:
            fail("unexpected publish target //{}:{}; remove it from {}/BUILD.bazel or add its image to the bundle map".format(package, target, package))
    for target, image in expected.items():
        if target not in rules:
            fail("missing publish target //{}:{}; restore its oci_push in {}/BUILD.bazel".format(package, target, package))
        rule = rules[target]
        if rule["kind"] != "oci_push" or rule.get("image") != image:
            fail("//{}:{} must be an oci_push of {} in {}/BUILD.bazel, got {} of {}".format(package, target, image, package, rule["kind"], rule.get("image")))

verify_main_ci_artifacts = macro(
    implementation = _verify_main_ci_artifacts_impl,
    attrs = {
        "images": attr.string_dict(mandatory = True, configurable = False),
        "prefix": attr.string(mandatory = True, configurable = False),
    },
    finalizer = True,
)
