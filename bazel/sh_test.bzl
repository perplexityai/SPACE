"""Thin Bazel-native sh_test macro with optional hermetic system_tools."""

load("@rules_shell//shell:sh_test.bzl", "sh_test")
load("//bazel/system_tools:defs.bzl", "system_tools_env")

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
        sh_test(
            name = name,
            srcs = ["//bazel/system_tools:system_tools.sh"],
            args = ["$(rootpath {})".format(src)] + list(args or []),
            data = st.data + [src],
            env = st.env,
            tags = list(tags or []),
            timeout = timeout,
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
