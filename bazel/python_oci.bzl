"""Rules exposing hermetic Python runtimes and pip site-packages to rules_pkg."""

load("@rules_pkg//pkg:providers.bzl", "PackageFilesInfo")
load("@rules_python//python:defs.bzl", "PyInfo")

def _site_packages_files_impl(ctx):
    file_depsets = []
    for dep in ctx.attr.deps:
        if PyInfo in dep:
            file_depsets.append(dep[PyInfo].transitive_sources)
        default_info = dep[DefaultInfo]
        file_depsets.append(default_info.files)
        if default_info.default_runfiles:
            file_depsets.append(default_info.default_runfiles.files)

    dest_src_map = {}
    inputs = []
    marker = "/site-packages/"
    for f in depset(transitive = file_depsets).to_list():
        idx = f.path.find(marker)
        if idx < 0:
            continue
        rel = f.path[idx + len(marker):]
        if not rel or rel in dest_src_map:
            continue
        dest_src_map[rel] = f
        inputs.append(f)

    return [
        DefaultInfo(files = depset(inputs)),
        PackageFilesInfo(
            attributes = {},
            dest_src_map = dest_src_map,
        ),
    ]

python_site_packages_files = rule(
    implementation = _site_packages_files_impl,
    attrs = {
        "deps": attr.label_list(
            mandatory = True,
            doc = "Python library targets (such as @pip//... targets) whose transitive site-packages are packaged.",
        ),
    },
    doc = "Collects transitive site-packages files into a rules_pkg PackageFilesInfo for pkg_tar.",
)

def _runtime_files_impl(ctx):
    py3_runtime = ctx.toolchains["@rules_python//python:toolchain_type"].py3_runtime
    prefix = ctx.attr.prefix.strip("/")
    dest_src_map = {}
    inputs = []
    for f in py3_runtime.files.to_list():
        # Strip `external/<repo>/` to get the runtime-relative path (bin/..., lib/..., etc.).
        parts = f.path.split("/")
        if len(parts) < 3 or parts[0] != "external":
            continue
        rel = "/".join(parts[2:])
        if not rel:
            continue
        dest = "{}/{}".format(prefix, rel) if prefix else rel
        if dest in dest_src_map:
            continue
        dest_src_map[dest] = f
        inputs.append(f)

    return [
        DefaultInfo(files = depset(inputs)),
        PackageFilesInfo(
            attributes = {},
            dest_src_map = dest_src_map,
        ),
    ]

python_runtime_files = rule(
    implementation = _runtime_files_impl,
    attrs = {
        "prefix": attr.string(
            default = "",
            doc = "Optional destination directory prefix inside the package (e.g. /space/smoke/venv).",
        ),
    },
    doc = "Exposes the hermetic Python 3 toolchain runtime as a rules_pkg PackageFilesInfo for pkg_tar.",
    toolchains = ["@rules_python//python:toolchain_type"],
)
