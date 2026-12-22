"""sh_test wrapper for the checks in //bazel/iac:static_check.sh."""

load("@rules_shell//shell:sh_test.bzl", "sh_test")

def iac_test(name, mode, tool, srcs, args = None, data = None, **kwargs):
    """Run one static_check.sh mode over exactly `srcs`.

    The script stages each source by its runfiles key, keeping its workspace
    path, so the tools see only declared inputs in any runfiles layout.

    Args:
      name: Test name.
      mode: static_check.sh mode.
      tool: Label of the pinned tool the mode runs.
      srcs: Sources to stage. Workspace-relative paths in `args` refer to them.
      args: Mode arguments after the tool.
      data: Other runfiles the arguments name, such as a second tool.
      **kwargs: Passed to sh_test (size, tags and so on).
    """
    native.filegroup(
        name = name + "_srcs",
        testonly = True,
        srcs = srcs,
        visibility = ["//visibility:private"],
    )
    sh_test(
        name = name,
        srcs = ["//bazel/iac:static_check.sh"],
        args = [mode, "$(rlocationpath %s)" % tool] + (args or []) +
               ["--srcs", "$(rlocationpaths :%s_srcs)" % name],
        data = [tool, ":%s_srcs" % name] + (data or []),
        deps = ["@rules_shell//shell/runfiles"],
        **kwargs
    )
