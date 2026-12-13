"""Bazel macro for Node.js tests and TypeScript checks."""

load("@rules_shell//shell:sh_test.bzl", "sh_test")

def node_test(
        name,
        srcs,
        test_args,
        command = "node",
        data = [],
        node_modules = None,
        workdir = "",
        **kwargs):
    """Runs a Node.js test or tool binary hermetically via @rules_shell//shell/runfiles.

    Args:
      name: Name of the generated sh_test target.
      srcs: Package source and test files.
      test_args: Arguments passed to command.
      command: Executable to invoke (node or a binary in node_modules/.bin).
      data: Additional runtime files outside the package directory.
      node_modules: Optional node_modules.tar archive produced by npm_lock.
      workdir: Repo-relative working directory for the Node package.
      **kwargs: Additional attributes forwarded to sh_test.
    """
    input_labels = list(srcs) + list(data)
    args = [
        "--node",
        "$(rlocationpath //bazel:node_bin)",
        "--command",
        command,
    ]
    if workdir:
        args.extend(["--workdir", workdir])
    if node_modules:
        args.extend(["--node-modules", "$(rlocationpath %s)" % node_modules])
    args.append("--inputs")
    args.extend(["$(rlocationpaths %s)" % label for label in input_labels])
    args.append("--")
    args.extend(test_args)

    test_data = ["//bazel:node_bin"] + input_labels
    if node_modules:
        test_data.append(node_modules)

    sh_test(
        name = name,
        srcs = ["//bazel:node_test_runner.sh"],
        args = args,
        data = test_data,
        deps = ["@rules_shell//shell/runfiles"],
        **kwargs
    )
