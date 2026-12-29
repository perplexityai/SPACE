"""Executable Bazel rules for running pinned IaC tools and workspace scripts."""

def _rlocationpath(ctx, file):
    if file.short_path.startswith("../"):
        return file.short_path[3:]
    return "{}/{}".format(ctx.workspace_name, file.short_path)

def _iac_run_impl(ctx):
    if ctx.attr.mode == "script" and not ctx.attr.script:
        fail("iac_run with mode='script' requires a non-empty script attribute")
    if ctx.attr.mode == "terraform" and "terraform" not in ctx.attr.tools.values():
        fail("iac_run with mode='terraform' requires a tool mapped to 'terraform'")

    cfg_lines = [
        "mode=" + ctx.attr.mode,
        "root_dir=" + ctx.attr.root_dir,
    ]
    if ctx.attr.script:
        cfg_lines.append("script=" + ctx.attr.script)

    tool_files = []
    transitive_runfiles = [ctx.attr._runfiles[DefaultInfo].default_runfiles]

    for target, bin_name in sorted(ctx.attr.tools.items(), key = lambda item: item[1]):
        files = target[DefaultInfo].files.to_list()
        if len(files) != 1:
            fail("tool {} must provide exactly one file, got {}".format(target.label, len(files)))
        tool_file = files[0]
        tool_files.append(tool_file)
        transitive_runfiles.append(target[DefaultInfo].default_runfiles)
        cfg_lines.append("tool={}={}".format(bin_name, _rlocationpath(ctx, tool_file)))

    for target in ctx.attr.data:
        transitive_runfiles.append(target[DefaultInfo].default_runfiles)

    launcher = ctx.actions.declare_file(ctx.label.name)
    ctx.actions.symlink(
        output = launcher,
        target_file = ctx.file._runner,
        is_executable = True,
    )

    cfg = ctx.actions.declare_file(ctx.label.name + ".iac_run.cfg")
    ctx.actions.write(
        output = cfg,
        content = "\n".join(cfg_lines) + "\n",
        is_executable = False,
    )

    runfiles = ctx.runfiles(files = [ctx.file._runner, cfg] + tool_files)
    for rf in transitive_runfiles:
        runfiles = runfiles.merge(rf)

    return [
        DefaultInfo(
            executable = launcher,
            runfiles = runfiles,
        ),
    ]

_iac_run = rule(
    implementation = _iac_run_impl,
    executable = True,
    attrs = {
        "data": attr.label_list(allow_files = True),
        "mode": attr.string(
            mandatory = True,
            values = ["terraform", "script"],
        ),
        "root_dir": attr.string(mandatory = True),
        "script": attr.string(default = ""),
        "tools": attr.label_keyed_string_dict(
            allow_files = True,
            mandatory = True,
        ),
        "_runfiles": attr.label(default = "@rules_shell//shell/runfiles"),
        "_runner": attr.label(
            allow_single_file = True,
            default = "//bazel/iac:iac_run.sh",
        ),
    },
)

def iac_terraform_run(name, root_dir, tool = "//bazel/iac:terraform", extra_tools = None, data = None, **kwargs):
    """Declare a runnable target that executes pinned Terraform in `root_dir`.

    Args:
      name: Target name.
      root_dir: Workspace-relative Terraform root directory.
      tool: Label of the pinned Terraform binary.
      extra_tools: Optional dict mapping tool labels to PATH binary names.
      data: Optional additional runfiles.
      **kwargs: Additional rule attributes (visibility, target_compatible_with, etc.).
    """
    tools = {tool: "terraform"}
    if extra_tools:
        for label, bin_name in extra_tools.items():
            tools[label] = bin_name
    _iac_run(
        name = name,
        mode = "terraform",
        root_dir = root_dir,
        tools = tools,
        data = data or [],
        **kwargs
    )

def iac_script_run(name, root_dir, script, tools, data = None, **kwargs):
    """Declare a runnable target that executes `script` in `root_dir` with pinned tools on PATH.

    Args:
      name: Target name.
      root_dir: Workspace-relative directory containing `script`.
      script: Executable script path relative to `root_dir`.
      tools: Dict mapping pinned tool labels to PATH binary names.
      data: Optional additional runfiles.
      **kwargs: Additional rule attributes (visibility, target_compatible_with, etc.).
    """
    _iac_run(
        name = name,
        mode = "script",
        root_dir = root_dir,
        script = script,
        tools = tools,
        data = data or [],
        **kwargs
    )
