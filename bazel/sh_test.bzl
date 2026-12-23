"""Thin Bazel-native sh_test macro with optional hermetic system_tools."""

# Load sh_test through the root-only shim: rules_shell is a dev_dependency, so
# downstream Bzlmod consumers of @space see a no-op instead of an unresolvable
# repo. Packages that production targets depend on must still not load this
# file: SPACE crates consumed as Cargo git sources cannot see the shim either.
load("@space_dev_test_rules//:defs.bzl", "sh_test")
load("//bazel/system_tools:defs.bzl", "system_tools_env")

def assert_sh_test_parity(srcs, data_by_src, extra_maps = None):
    """Fail at Bazel loading time if discovered test-*.sh scripts drift from BUILD maps.

    Args:
      srcs: Discovered shell test script names (e.g. sorted(glob(["test-*.sh"]))).
      data_by_src: Dict mapping each script name to its runtime data deps.
      extra_maps: Optional dict of {map_name: dict} whose keys must be a subset of srcs.
    """
    if not srcs:
        fail("expected at least one shell test script")
    src_set = {src: True for src in srcs}
    missing = [src for src in srcs if src not in data_by_src]
    if missing:
        fail("shell test(s) missing from _SH_TEST_DATA: {}".format(", ".join(missing)))
    stale = sorted([src for src in data_by_src if src not in src_set])
    if stale:
        fail("stale _SH_TEST_DATA entries with no matching script: {}".format(", ".join(stale)))
    for map_name, mapping in (extra_maps or {}).items():
        stale_extra = sorted([src for src in mapping if src not in src_set])
        if stale_extra:
            fail("stale {} entries with no matching script: {}".format(map_name, ", ".join(stale_extra)))

def space_sh_test(
        name,
        src,
        data = None,
        args = None,
        env = None,
        system_tools = None,
        tags = None,
        timeout = "short",
        **kwargs):
    """Declare a Bazel sh_test, prepending system_tools onto PATH when requested.

    Args:
      name: Target name.
      src: Package-relative shell test script (e.g. "test-foo.sh").
      data: Runtime data targets.
      args: Additional CLI arguments passed to the test script.
      env: Additional environment variables.
      system_tools: Labels of //bazel/system_tools:* targets to prepend to PATH.
      tags: Bazel test tags.
      timeout: Bazel test timeout.
      **kwargs: Additional keyword arguments forwarded to sh_test.
    """
    st = system_tools_env(system_tools, env = env, data = data)
    if system_tools:
        sh_env = dict(st.env)
        sh_env.pop("SPACE_BAZEL_SYSTEM_TOOLS_PATH", None)
        sh_env["SPACE_BAZEL_SYSTEM_TOOLS_RLOCATIONS"] = " ".join(
            ["$(rlocationpaths {})".format(tool) for tool in system_tools],
        )
        deps = list(kwargs.pop("deps", None) or [])
        if "@rules_shell//shell/runfiles" not in deps:
            deps.append("@rules_shell//shell/runfiles")
        sh_test(
            name = name,
            srcs = ["//bazel/system_tools:system_tools.sh"],
            args = ["$(rlocationpath {})".format(src)] + list(args or []),
            data = st.data + [src],
            env = sh_env,
            tags = list(tags or []),
            timeout = timeout,
            deps = deps,
            **kwargs
        )
        return

    sh_test(
        name = name,
        srcs = [src],
        args = list(args or []),
        data = st.data,
        env = st.env,
        tags = list(tags or []),
        timeout = timeout,
        **kwargs
    )
