"""Thin Bazel-native py_test macro for pytest suites."""

load("@rules_python//python:py_test.bzl", "py_test")

def space_py_test(
        name,
        srcs,
        deps = None,
        explicit_deps = None,
        data = None,
        env = None,
        args = None,
        tags = None,
        timeout = "short",
        **kwargs):
    """Declare a Bazel py_test executing pytest over srcs.

    Args:
      name: Target name.
      srcs: Package-relative Python test source files.
      deps: Python library dependencies (managed by Gazelle).
      explicit_deps: Additional Python dependencies not visible from static imports.
      data: Additional runtime data targets.
      env: Additional environment variables.
      args: Additional pytest CLI arguments.
      tags: Bazel test tags.
      timeout: Bazel test timeout.
      **kwargs: Additional keyword arguments forwarded to py_test.
    """
    pkg = native.package_name()
    test_paths = [
        "{}/{}".format(pkg, src) if pkg else src
        for src in srcs
        if src.endswith(".py") and not src.endswith("__init__.py")
    ]
    if not test_paths:
        return

    merged_env = {"SPACE_TEST_DEPS_REQUIRED": "0"}
    if env:
        merged_env.update(env)

    merged_deps = ["@pip//pytest"]
    for dep in list(deps or []) + list(explicit_deps or []):
        if dep not in merged_deps:
            merged_deps.append(dep)

    py_test(
        name = name,
        srcs = ["//bazel:pytest_main.py"] + list(srcs),
        main = "//bazel:pytest_main.py",
        precompile = "disabled",
        args = test_paths + list(args or []),
        data = list(data or []),
        env = merged_env,
        tags = list(tags or []),
        timeout = timeout,
        deps = merged_deps,
        **kwargs
    )
