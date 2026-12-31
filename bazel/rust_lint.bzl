"""Lint outputs for Rust targets that wildcard builds cannot reach."""

load("@rules_rust//rust:defs.bzl", "rust_clippy_aspect", "rustfmt_aspect")

def _rust_lint_checks_impl(ctx):
    checks = ctx.attr.target[OutputGroupInfo]
    return [
        OutputGroupInfo(
            clippy_checks = checks.clippy_checks,
            rustfmt_checks = checks.rustfmt_checks,
        ),
    ]

rust_lint_checks = rule(
    implementation = _rust_lint_checks_impl,
    doc = """Exposes a `manual` Rust target's Clippy and rustfmt checks.

The `.bazelrc` lint aspects apply only to targets a build names, and `//...`
leaves out `manual` ones, so without this their code would not be linted.""",
    attrs = {
        "target": attr.label(
            mandatory = True,
            aspects = [rust_clippy_aspect, rustfmt_aspect],
        ),
    },
)
