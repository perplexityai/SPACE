"""Thin Bazel-native py_test macro for pytest suites."""

load("@rules_python//python:py_test.bzl", "py_test")
load(
    "@space_dev_test_rules//:defs.bzl",
    _DEV_TEST_RULES_ENABLED = "ENABLED",
    _service_test = "service_test",
)
load("//bazel/system_tools:defs.bzl", "system_tools_env")

# A test tagged `service-postgres` runs against this `rules_itest` Postgres,
# started for the test and stopped after it. `bazel/pytest_main.py` turns its
# assigned port into the database URL the tests read.
_POSTGRES_SERVICE = "//bazel/itest:bare_postgres"

def space_py_test(
        name,
        srcs,
        deps = None,
        explicit_deps = None,
        data = None,
        env = None,
        system_tools = None,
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
      system_tools: Labels of //bazel/system_tools:* targets to prepend to PATH.
      args: Additional pytest CLI arguments.
      tags: Bazel test tags. `service-postgres` starts a Postgres for the test.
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

    st = system_tools_env(system_tools, env = env, data = data)
    merged_deps = ["@pip//pytest"]
    for dep in list(deps or []) + list(explicit_deps or []):
        if dep not in merged_deps:
            merged_deps.append(dep)

    tags = list(tags or [])
    if "service-postgres" not in tags:
        py_test(
            name = name,
            srcs = ["//bazel:pytest_main.py"] + list(srcs),
            main = "//bazel:pytest_main.py",
            precompile = "disabled",
            args = test_paths + list(args or []),
            data = st.data,
            env = st.env or None,
            tags = tags,
            timeout = timeout,
            deps = merged_deps,
            **kwargs
        )
        return

    if not _DEV_TEST_RULES_ENABLED:
        return

    # psycopg loads its libpq from this wheel, which no test imports by name.
    if "@pip//psycopg_binary" not in merged_deps:
        merged_deps.append("@pip//psycopg_binary")
    raw_name = "_" + name + "_raw"
    visibility = kwargs.pop("visibility", None)
    py_test(
        name = raw_name,
        srcs = ["//bazel:pytest_main.py"] + list(srcs),
        main = "//bazel:pytest_main.py",
        precompile = "disabled",
        data = st.data,
        env = st.env or None,
        tags = [tag for tag in tags if tag != "manual"] + ["manual"],
        timeout = timeout,
        visibility = ["//visibility:private"],
        deps = merged_deps,
        **kwargs
    )
    _service_test(
        name = name,
        args = test_paths + list(args or []),
        env = {"SPACE_ITEST_POSTGRES_LABEL": _POSTGRES_SERVICE},
        services = [_POSTGRES_SERVICE],
        tags = tags,
        test = ":" + raw_name,
        timeout = timeout,
        visibility = visibility,
    )
