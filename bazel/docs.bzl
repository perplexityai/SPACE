"""Bazel macros for the SPACE Guide, API Reference, and Docs Site."""

load("@bazel_lib//lib:run_binary.bzl", "run_binary")
load("@rules_shell//shell:sh_test.bzl", "sh_test")

_DOCS_TOOL_SRCS = [
    "//bazel:mdbook_bin",
    "//:node_modules/esbuild",
    "@rules_nodejs//nodejs:current_node_runtime",
]

_DOCS_TOOL_ENV = {
    "SPACE_DOCS_ESBUILD_RLOCS": "$(rlocationpaths //:node_modules/esbuild)",
    "SPACE_DOCS_MDBOOK_RLOC": "$(rlocationpath //bazel:mdbook_bin)",
    "SPACE_DOCS_NODE_RUNTIME_RLOCS": "$(rlocationpaths @rules_nodejs//nodejs:current_node_runtime)",
}

def docs_mermaid_bundle(name, srcs, visibility = None):
    """Bundles the offline Mermaid diagram runtime using the hermetic docs runner."""
    outs = [
        "diagram/mermaid.min.js",
        "diagram/MERMAID-LICENSES.txt",
        "diagram/metafile.json",
    ]
    run_binary(
        name = name,
        srcs = list(srcs) + _DOCS_TOOL_SRCS,
        outs = outs,
        args = [
            "--mode",
            "mermaid-bundle",
            "--out-js",
            "$(execpath diagram/mermaid.min.js)",
            "--out-licenses",
            "$(execpath diagram/MERMAID-LICENSES.txt)",
            "--out-meta",
            "$(execpath diagram/metafile.json)",
            "--repo-inputs",
        ] + ["$(execpaths %s)" % s for s in srcs],
        env = _DOCS_TOOL_ENV,
        mnemonic = "DocsMermaidBundle",
        progress_message = "Bundling offline Mermaid diagram runtime %{label}",
        tool = "//bazel:docs_runner",
        visibility = visibility,
    )

def docs_guide(name, out, mermaid_bundle, repo_inputs, visibility = None):
    """Builds the SPACE Guide into a deterministic tar archive."""
    run_binary(
        name = name,
        srcs = list(repo_inputs) + [mermaid_bundle] + _DOCS_TOOL_SRCS,
        outs = [out],
        args = [
            "--mode",
            "guide",
            "--output",
            "$(execpath %s)" % out,
            "--diagrams",
            "$(execpaths %s)" % mermaid_bundle,
            "--repo-inputs",
        ] + ["$(execpaths %s)" % r for r in repo_inputs],
        env = _DOCS_TOOL_ENV,
        mnemonic = "DocsGuideBuild",
        progress_message = "Building SPACE Guide %{label}",
        tool = "//bazel:docs_runner",
        visibility = visibility,
    )

def docs_api_reference(name, out, openapi_spec, repo_inputs, visibility = None):
    """Builds the SPACE API Reference into a deterministic tar archive."""
    run_binary(
        name = name,
        srcs = list(repo_inputs) + [openapi_spec] + _DOCS_TOOL_SRCS,
        outs = [out],
        args = [
            "--mode",
            "api-reference",
            "--output",
            "$(execpath %s)" % out,
            "--openapi-spec",
            "$(execpath %s)" % openapi_spec,
            "--repo-inputs",
        ] + ["$(execpaths %s)" % r for r in repo_inputs],
        env = _DOCS_TOOL_ENV,
        mnemonic = "DocsApiReferenceBuild",
        progress_message = "Building SPACE API Reference %{label}",
        tool = "//bazel:docs_runner",
        visibility = visibility,
    )

def docs_site(name, out, guide, api_reference, repo_inputs, visibility = None):
    """Assembles the combined SPACE documentation site into a deterministic tar archive."""
    run_binary(
        name = name,
        srcs = list(repo_inputs) + [guide, api_reference] + _DOCS_TOOL_SRCS,
        outs = [out],
        args = [
            "--mode",
            "site",
            "--output",
            "$(execpath %s)" % out,
            "--guide",
            "$(execpath %s)" % guide,
            "--api-reference",
            "$(execpath %s)" % api_reference,
            "--repo-inputs",
        ] + ["$(execpaths %s)" % r for r in repo_inputs],
        env = _DOCS_TOOL_ENV,
        mnemonic = "DocsSiteAssemble",
        progress_message = "Assembling SPACE documentation site %{label}",
        tool = "//bazel:docs_runner",
        visibility = visibility,
    )

def docs_guide_test(name, guide, mermaid_bundle, repo_inputs, **kwargs):
    """Runs docs/book/test.py against the built SPACE Guide via @rules_shell//shell/runfiles."""
    env = dict(_DOCS_TOOL_ENV)
    env.update(kwargs.pop("env", None) or {})
    sh_test(
        name = name,
        srcs = ["//bazel:docs_guide_test.sh"],
        args = [
            "--runner",
            "$(rlocationpath //bazel:docs_runner)",
            "--guide",
            "$(rlocationpath %s)" % guide,
            "--diagrams",
            "$(rlocationpaths %s)" % mermaid_bundle,
            "--repo-inputs",
        ] + ["$(rlocationpaths %s)" % r for r in repo_inputs],
        data = [
            "//bazel:docs_runner",
            guide,
            mermaid_bundle,
        ] + list(repo_inputs) + _DOCS_TOOL_SRCS,
        env = env,
        deps = ["@rules_shell//shell/runfiles"],
        **kwargs
    )
