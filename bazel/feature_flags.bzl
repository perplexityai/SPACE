"""Check the normal and proc-macro dependency graphs of the two public feature sets."""

load("@rules_rust//rust:defs.bzl", "rust_common")

_CratesInfo = provider("Crates reachable via Rust dependencies.", fields = {"names": "Transitive Rust crate names."})

def _crate_names_impl(target, ctx):
    if rust_common.crate_info not in target:
        return [_CratesInfo(names = depset())]
    return [_CratesInfo(names = depset(
        [target[rust_common.crate_info].name],
        transitive = [
            dep[_CratesInfo].names
            for attr_name in ("deps", "proc_macro_deps")
            for dep in getattr(ctx.rule.attr, attr_name, [])
            if _CratesInfo in dep
        ],
    ))]

_crate_names = aspect(
    implementation = _crate_names_impl,
    attr_aspects = ["deps", "proc_macro_deps"],
)

def _graph_test_impl(ctx):
    errors = []
    for target, adapter in [(ctx.attr.sdk_free, False), (ctx.attr.default_features, True)]:
        names = target[_CratesInfo].names.to_list()
        for name in ["pplx_space_feature_flags", "pplx_space_metrics_emit", "serde_json", "tracing"]:
            if name not in names:
                errors.append("%s missing %s" % (target.label, name))
        for name in ["eppo", "eppo_core", "open_feature_flagd"]:
            if name in names:
                errors.append("%s unexpectedly includes %s" % (target.label, name))
        if ("open_feature" in names) != adapter:
            errors.append("%s expected open_feature present = %s" % (target.label, adapter))
    return [AnalysisTestResultInfo(success = not errors, message = "\n".join(errors))]

feature_flags_graph_test = rule(
    implementation = _graph_test_impl,
    analysis_test = True,
    attrs = {
        "default_features": attr.label(mandatory = True, aspects = [_crate_names]),
        "sdk_free": attr.label(mandatory = True, aspects = [_crate_names]),
    },
)
