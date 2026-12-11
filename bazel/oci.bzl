"""Hermetic Bazel rules for SPACE OCI images and release artifacts."""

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
