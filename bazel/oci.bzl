"""Hermetic Bazel rules for SPACE OCI images and release artifacts."""

load("@rules_python//python:py_binary.bzl", "py_binary")
load("@rules_python//python:py_executable_info.bzl", "PyExecutableInfo")
load("@rules_python//python:py_test.bzl", "py_test")
load("@with_cfg.bzl", "with_cfg")

def _rust_context_impl(_settings, attr):
    return {"//bazel/core:rust_context": attr.context}

_rust_context = transition(
    implementation = _rust_context_impl,
    inputs = [],
    outputs = ["//bazel/core:rust_context"],
)

def _image_rust_input_impl(ctx):
    return [DefaultInfo(files = depset(ctx.files.deps))]

# Like a filegroup, but apply the image's feature context only to these
# inputs. Use deps so the normal Rust graph guard follows the transitioned edge.
image_rust_input = rule(
    implementation = _image_rust_input_impl,
    attrs = {
        "context": attr.string(mandatory = True),
        "deps": attr.label_list(cfg = _rust_context, mandatory = True),
        "_allowlist_function_transition": attr.label(
            default = "@bazel_tools//tools/allowlists/function_transition_allowlist",
        ),
    },
)

# Build py_binary targets with rules_python's shell bootstrap so launchers
# packaged into minimal Debian OCI images exec the bundled hermetic Python
# runtime directly instead of requiring a system python3 on PATH, without
# altering the top-level build configuration for the rest of the workspace.
oci_py_binary, _oci_py_binary_internal = (
    with_cfg(py_binary, extra_providers = [PyExecutableInfo])
        .set(
        Label("@rules_python//python/config_settings:bootstrap_impl"),
        "script",
    )
        .build()
)

def _guest_update_catalog_dir_impl(ctx):
    out_dir = ctx.actions.declare_directory(ctx.label.name)
    args = ctx.actions.args()
    args.add(ctx.info_file)
    args.add(out_dir.path)
    args.add(ctx.file.spaced)
    args.add(ctx.file.spaced_svc)
    args.add(ctx.file.required_since)
    args.add(ctx.attr.version)
    args.add(ctx.attr.arch)
    args.add(ctx.executable.agent_bundle_tool)
    args.add(ctx.executable.install_agent_bundle_tool)
    ctx.actions.run(
        executable = ctx.executable._tool,
        arguments = [args],
        inputs = [
            ctx.info_file,
            ctx.file.spaced,
            ctx.file.spaced_svc,
            ctx.file.required_since,
        ],
        tools = [
            ctx.attr.agent_bundle_tool[DefaultInfo].files_to_run,
            ctx.attr.install_agent_bundle_tool[DefaultInfo].files_to_run,
        ],
        outputs = [out_dir],
        mnemonic = "GuestUpdateCatalog",
        progress_message = "Building guest-update catalog for %{label}",
    )
    return [DefaultInfo(files = depset([out_dir]))]

guest_update_catalog_dir = rule(
    implementation = _guest_update_catalog_dir_impl,
    attrs = {
        "agent_bundle_tool": attr.label(
            cfg = "exec",
            executable = True,
            mandatory = True,
        ),
        "arch": attr.string(
            default = "x86_64",
            values = ["x86_64", "aarch64"],
        ),
        "install_agent_bundle_tool": attr.label(
            cfg = "exec",
            executable = True,
            mandatory = True,
        ),
        "required_since": attr.label(allow_single_file = True, mandatory = True),
        "spaced": attr.label(allow_single_file = True, mandatory = True),
        "spaced_svc": attr.label(allow_single_file = True, mandatory = True),
        "version": attr.string(mandatory = True),
        "_tool": attr.label(
            cfg = "exec",
            default = Label("//bazel:guest_update_catalog"),
            executable = True,
        ),
    },
    doc = "Generate the stamped guest-update descriptor, payload, and catalog tree.",
)

def space_oci_image_test(
        name,
        image,
        configs,
        platform = None,
        args = None,
        size = "small",
        timeout = "short",
        **kwargs):
    """Verify an oci_image layout directly against container-structure-test YAML specs.

    Consumes the `oci_image` layout directory directly via `//bazel:verify_oci_image.py`
    without assembling an uncompressed Docker-save tarball (`oci_load`) or extracting
    layer payloads. Supports `metadataTest`, `fileExistenceTests`, and `fileContentTests`.

    Args:
      name: Test target name.
      image: Label of the `oci_image` target to verify.
      configs: List (or `select(...)` resolving to a list) of YAML spec labels.
      platform: Optional expected OCI platform string (e.g. `"linux/amd64"`).
      args: Optional extra CLI args (supports `select(...)`, e.g. for `--platform`).
      size: Bazel test size (defaults to `"small"`).
      timeout: Bazel test timeout (defaults to `"short"`).
      **kwargs: Additional keyword arguments forwarded to `py_test`.
    """
    configs_group = "_" + name + "_configs"
    native.filegroup(
        name = configs_group,
        srcs = configs,
    )
    test_args = [
        "--image",
        "$(rlocationpath {})".format(image),
    ]
    if platform != None:
        test_args = test_args + ["--platform", platform]
    if args != None:
        test_args = test_args + args
    test_args = test_args + [
        "--configs",
        "$(rlocationpaths :{})".format(configs_group),
    ]

    py_test(
        name = name,
        size = size,
        timeout = timeout,
        srcs = ["//bazel:verify_oci_image.py"],
        args = test_args,
        data = [
            image,
            ":" + configs_group,
        ],
        main = "//bazel:verify_oci_image.py",
        deps = [
            "@pip//pyyaml",
            "@rules_python//python/runfiles",
        ],
        **kwargs
    )
