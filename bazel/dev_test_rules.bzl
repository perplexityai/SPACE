"""Exposes dev-only test rule loaders when SPACE is the root Bzlmod module.

When SPACE is consumed as a downstream Bzlmod dependency, the generated
repository omits loads of dev_dependency = True repositories (@rules_itest,
@rules_python, @rules_shell) so consumers can evaluate @space//crates/... without
pulling SPACE's test-only dependencies.
"""

def _space_dev_test_rules_repo_impl(repository_ctx):
    repository_ctx.file("BUILD.bazel", "")
    if repository_ctx.attr.enabled:
        repository_ctx.file(
            "defs.bzl",
            """load("@rules_itest//:itest.bzl", _service_test = "service_test")
load("@rules_python//python:py_test.bzl", _py_test = "py_test")
load("@rules_shell//shell:sh_test.bzl", _sh_test = "sh_test")

ENABLED = True
py_test = _py_test
service_test = _service_test
sh_test = _sh_test
""",
        )
    else:
        repository_ctx.file(
            "defs.bzl",
            """ENABLED = False

def py_test(**_kwargs):
    pass

def service_test(**_kwargs):
    pass

def sh_test(**_kwargs):
    pass
""",
        )

_space_dev_test_rules_repo = repository_rule(
    implementation = _space_dev_test_rules_repo_impl,
    attrs = {
        "enabled": attr.bool(mandatory = True),
    },
)

def _space_dev_test_rules_ext_impl(module_ctx):
    is_root = any([mod.is_root for mod in module_ctx.modules])
    _space_dev_test_rules_repo(
        name = "space_dev_test_rules",
        enabled = is_root,
    )
    return module_ctx.extension_metadata(reproducible = True)

dev_test_rules = module_extension(
    implementation = _space_dev_test_rules_ext_impl,
)
