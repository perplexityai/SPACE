"""Extract configured Rust dependency and feature facts, without compiling the roots."""

load("@bazel_skylib//rules:common_settings.bzl", "BuildSettingInfo")
load("@space_dev_test_rules//:defs.bzl", "py_test", _DEV_TEST_RULES_ENABLED = "ENABLED")
load("@with_cfg.bzl", "with_cfg")

def rust_graph_test(name, graph, visibility = None, target_compatible_with = None):
    """Checks a configured Rust graph using its embedded constraints."""
    if not _DEV_TEST_RULES_ENABLED:
        return
    py_test(
        name = name,
        size = "small",
        srcs = ["//bazel:rust_graph_test.py"],
        args = ["$(rlocationpath %s)" % graph],
        data = [graph],
        main = "//bazel:rust_graph_test.py",
        target_compatible_with = target_compatible_with,
        visibility = visibility,
        deps = ["@rules_python//python/runfiles"],
    )

# Check the release feature closure without stamping the lint build.
# buildifier: disable=unused-variable
release_features_filegroup, _release_features_internal = (
    with_cfg(native.filegroup)
        .set(Label("//bazel/core:release_features"), True)
        .build()
)

_GraphInfo = provider("Configured Rust crate and transitive graph rows.", fields = ["crate", "rows"])

# with_cfg wraps its target in a transitioning alias with an `exports` edge.
# filegroup -> oci_image -> pkg_tar -> rust_binary, then normal, proc macro
# and build-script deps. Scope the normal graph separately (no image edges).
_IMAGE_EDGES = ["exports", "srcs", "tars", "base", "deps", "proc_macro_deps", "build_script", "crate"]

def _collect(target, ctx, edges):
    attrs = ctx.rule.attr
    children = []
    deps = []
    for edge in edges:
        value = getattr(attrs, edge, None)
        for child in value if type(value) == "list" else [value]:
            if type(child) != "Target" or _GraphInfo not in child:
                continue
            graph = child[_GraphInfo]
            children.append(graph.rows)
            if edge == "deps" and graph.crate:
                deps.append(graph.crate)

    rows = []
    crate = ""
    if hasattr(attrs, "crate_features"):
        crate = getattr(attrs, "crate_name", "") or target.label.name.replace("-", "_")
        workspace = target.label.repo_name == Label("//:Cargo.toml").repo_name
        rows.append(json.encode({
            "crate": crate,
            "deps": deps,
            "features": attrs.crate_features,
            "label": str(target.label),
            "workspace": workspace,
        }))
    return [_GraphInfo(crate = crate, rows = depset(rows, transitive = children))]

def _normal_impl(target, ctx):
    # rules_rust also carries the output of cargo_build_script in deps.
    if "build_script" in ctx.rule.kind or "proc_macro" in ctx.rule.kind:
        return [_GraphInfo(crate = "", rows = depset())]

    # A filegroup or with_cfg root forwards to its crates; every other rule
    # contributes only normal deps, never generated srcs.
    edges = ["srcs"] if ctx.rule.kind == "filegroup" else ["deps", "exports"]
    return _collect(target, ctx, edges)

def _image_impl(target, ctx):
    return _collect(target, ctx, _IMAGE_EDGES)

_normal = aspect(implementation = _normal_impl, attr_aspects = ["deps", "exports", "srcs"])
_image = aspect(implementation = _image_impl, attr_aspects = _IMAGE_EDGES)

def _graph_impl(ctx):
    # Check the actual build setting separately from the resulting closure.
    if hasattr(ctx.attr, "_release_features") and not ctx.attr._release_features[BuildSettingInfo].value:
        fail("release image graph requires --//bazel/core:release_features=true")
    out = ctx.actions.declare_file(ctx.label.name + ".json")
    ctx.actions.write(out, json.encode({
        "allowed": getattr(ctx.attr, "allowed", {}),
        "forbidden": getattr(ctx.attr, "forbidden", {}),
        "forbidden_crates": getattr(ctx.attr, "forbidden_crates", []),
        "forbidden_deps": getattr(ctx.attr, "forbidden_deps", {}),
        "required_deps": getattr(ctx.attr, "required_deps", {}),
        "required_features": getattr(ctx.attr, "required_features", {}),
        "required": ctx.attr.required,
        "rows": depset(transitive = [root[_GraphInfo].rows for root in ctx.attr.roots]).to_list(),
    }))
    return [DefaultInfo(files = depset([out]))]

rust_normal_graph = rule(
    implementation = _graph_impl,
    attrs = {
        "allowed": attr.string_list_dict(),
        "forbidden": attr.string_list_dict(),
        "forbidden_crates": attr.string_list(),
        "required": attr.string_list(),
        "required_features": attr.string_list_dict(),
        "roots": attr.label_list(aspects = [_normal], mandatory = True),
    },
)

rust_shipped_graph = rule(
    implementation = _graph_impl,
    attrs = {
        "forbidden": attr.string_list_dict(),
        "forbidden_deps": attr.string_list_dict(),
        "required": attr.string_list(),
        "required_deps": attr.string_list_dict(),
        "required_features": attr.string_list_dict(),
        "roots": attr.label_list(aspects = [_image], mandatory = True),
    },
)

rust_image_graph = rule(
    implementation = _graph_impl,
    attrs = {
        "required": attr.string_list(),
        "roots": attr.label_list(aspects = [_image], mandatory = True),
        "_release_features": attr.label(default = "//bazel/core:release_features"),
    },
)
