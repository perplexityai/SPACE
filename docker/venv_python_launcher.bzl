"""A `python3` that runs inside a packaged py_binary's rules_python venv."""

load("@rules_python//python:py_executable_info.bzl", "PyExecutableInfo")

def _runfiles_path(ctx, file):
    # The runfiles-root path of `file`, as rules_python lays out runfiles.
    if file.short_path.startswith("../"):
        return file.short_path[3:]
    return ctx.workspace_name + "/" + file.short_path

def _venv_python_launcher_impl(ctx):
    venv_python = ctx.attr.binary[PyExecutableInfo].venv_python_exe
    if venv_python == None:
        fail("{} has no rules_python venv".format(ctx.attr.binary.label))
    executable = ctx.attr.binary[DefaultInfo].files_to_run.executable
    out = ctx.actions.declare_file(ctx.label.name + "/python3")

    # The normal stage-1 bootstrap sets RUNFILES_DIR, but always runs the
    # application's stage 2. Here the caller chooses the script or -m/-c.
    ctx.actions.expand_template(
        template = ctx.file._template,
        output = out,
        substitutions = {
            "@@RUNFILES@@": "{}/{}.runfiles".format(ctx.attr.relative_bin_dir, executable.basename),
            "@@PYTHON@@": _runfiles_path(ctx, venv_python),
        },
        is_executable = True,
    )
    return [DefaultInfo(files = depset([out]))]

venv_python_launcher = rule(
    implementation = _venv_python_launcher_impl,
    doc = """Writes a `python3` shell launcher for a py_binary's venv interpreter.

The binary must be packaged with its runfiles under `relative_bin_dir`
relative to this launcher's installation directory. The
launcher execs the venv's `bin/python3` by its real path, so `pyvenv.cfg`
and the venv's `.pth` files apply and the binary's dependencies import.""",
    attrs = {
        "binary": attr.label(
            mandatory = True,
            providers = [PyExecutableInfo],
            doc = "The py_binary whose venv the launcher runs.",
        ),
        "relative_bin_dir": attr.string(
            mandatory = True,
            doc = "Path from the launcher directory to the packaged binary's directory.",
        ),
        "_template": attr.label(
            default = Label("//docker:venv_python_launcher.sh.tpl"),
            allow_single_file = True,
        ),
    },
)
