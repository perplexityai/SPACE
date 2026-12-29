"""Package declared archives as subcharts without dependency resolution.

The fixture needs to stage already pinned .tgz inputs alongside checkout
files, without running Helm dependency build or writing to charts/. Keep
this narrower than a rules_helm release: no repository or registry access.
"""

load("@with_cfg.bzl", "with_cfg")

# The local release helpers use Helm 3's list --all. Select its checked
# toolchain only for Kind; other Helm consumers retain their own version.
# buildifier: disable=unused-variable
kind_helm_filegroup, _kind_helm_filegroup_internal = (
    with_cfg(native.filegroup)
        .set(Label("@rules_helm//helm/settings:version"), "3.18.0")
        .build()
)

def _space_helm_packaged_chart_impl(ctx):
    helm_bin = ctx.file._helm
    out_name = ctx.attr.out or (ctx.label.name + ".tgz")
    out = ctx.actions.declare_file(out_name)

    args = ctx.actions.args()
    args.add("--helm", helm_bin)
    args.add("--chart-yaml", ctx.file.chart_yaml)
    args.add("--output", out)
    for src in ctx.files.srcs:
        args.add("--src", src)
    for dep in ctx.files.deps:
        args.add("--dep", dep)

    ctx.actions.run(
        executable = ctx.attr._packager[DefaultInfo].files_to_run,
        arguments = [args],
        inputs = depset(
            [ctx.file.chart_yaml, helm_bin] + ctx.files.srcs + ctx.files.deps,
        ),
        outputs = [out],
        mnemonic = "SpaceHelmPackage",
        progress_message = "Packaging Helm chart %{label}",
    )

    return [DefaultInfo(files = depset([out]))]

space_helm_packaged_chart = rule(
    implementation = _space_helm_packaged_chart_impl,
    attrs = {
        "chart_yaml": attr.label(
            allow_single_file = ["Chart.yaml"],
            mandatory = True,
        ),
        "deps": attr.label_list(
            allow_files = [".tgz"],
            doc = "Packaged subchart .tgz archives to stage under charts/.",
        ),
        "out": attr.string(
            doc = "Output archive filename (defaults to <name>.tgz).",
        ),
        "srcs": attr.label_list(
            allow_files = True,
            mandatory = True,
            doc = "Chart source files (excluding untracked charts/ output).",
        ),
        "_helm": attr.label(
            default = Label("//bazel/system_tools:kind_helm"),
            allow_single_file = True,
            cfg = "exec",
        ),
        "_packager": attr.label(
            default = Label("//bazel/helm:package_helm_chart"),
            executable = True,
            cfg = "exec",
        ),
    },
)
