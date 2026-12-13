"""Bazel-native Starlark rules for Node.js tests and TypeScript checks."""

def _node_test_impl(ctx):
    node_bin = ctx.executable._node
    node_rloc = node_bin.short_path
    script = ctx.actions.declare_file(ctx.label.name + "_test.sh")

    args_quoted = " ".join([
        "'%s'" % a.replace("'", "'\\''")
        for a in ctx.attr.test_args
    ])

    runfiles_files = [node_bin]
    for src in ctx.files.srcs:
        runfiles_files.append(src)
    for d in ctx.files.data:
        runfiles_files.append(d)

    if ctx.file.node_modules == None:
        # Lightweight mode: invoke node directly against Bazel runfiles with zero staging.
        workdir_cd = ""
        if ctx.attr.workdir:
            workdir_cd = "cd '%s'\n" % ctx.attr.workdir.replace("'", "'\\''")
        content = """#!/usr/bin/env bash
set -euo pipefail
NODE_BIN="$PWD/{node_rloc}"
{workdir_cd}exec "$NODE_BIN" {args} "$@"
""".format(
            node_rloc = node_rloc,
            workdir_cd = workdir_cd,
            args = args_quoted,
        )
    else:
        nm_tar = ctx.file.node_modules
        nm_rloc = nm_tar.short_path
        runfiles_files.append(nm_tar)
        workdir = ctx.attr.workdir
        if not workdir:
            fail("workdir is required when node_modules is set on %s" % ctx.label)

        manifest = ctx.actions.declare_file(ctx.label.name + ".inputs.manifest")
        staged_paths = sorted(depset([f.short_path for f in ctx.files.srcs + ctx.files.data]).to_list())
        ctx.actions.write(
            output = manifest,
            content = "\n".join(staged_paths) + "\n",
        )
        runfiles_files.append(manifest)

        cmd_exec = ctx.attr.command
        content = """#!/usr/bin/env bash
set -euo pipefail
SRC_ROOT="$PWD"
NODE_DIR="$(cd "$(dirname "$SRC_ROOT/{node_rloc}")" && pwd)"
NM_TAR="$SRC_ROOT/{nm_rloc}"
MANIFEST="$SRC_ROOT/{manifest_rloc}"

WORK_ROOT="${{TEST_TMPDIR}}/work"
PKG_DIR="$WORK_ROOT/{workdir}"
HOME_DIR="${{TEST_TMPDIR}}/home"
rm -rf "$WORK_ROOT" "$HOME_DIR"
mkdir -p "$PKG_DIR" "$HOME_DIR"

while IFS= read -r rel; do
  [[ -n "$rel" ]] || continue
  mkdir -p "$WORK_ROOT/$(dirname "$rel")"
  cp -RL "$SRC_ROOT/$rel" "$WORK_ROOT/$rel"
done < "$MANIFEST"
chmod -R u+w "$WORK_ROOT"
tar -xf "$NM_TAR" -C "$PKG_DIR"

export HOME="$HOME_DIR"
export PATH="$PKG_DIR/node_modules/.bin:$NODE_DIR:$PATH"
cd "$PKG_DIR"
exec {cmd} {args} "$@"
""".format(
            node_rloc = node_rloc,
            nm_rloc = nm_rloc,
            manifest_rloc = manifest.short_path,
            workdir = workdir.replace("'", "'\\''"),
            cmd = cmd_exec,
            args = args_quoted,
        )

    ctx.actions.write(
        output = script,
        content = content,
        is_executable = True,
    )

    return [
        DefaultInfo(
            executable = script,
            runfiles = ctx.runfiles(files = runfiles_files),
        ),
    ]

node_test = rule(
    implementation = _node_test_impl,
    test = True,
    attrs = {
        "command": attr.string(
            default = "node",
            doc = "Command to execute (node or a binary in node_modules/.bin such as tsc).",
        ),
        "data": attr.label_list(
            allow_files = True,
            doc = "Additional runtime files outside the package directory.",
        ),
        "node_modules": attr.label(
            allow_single_file = [".tar"],
            cfg = "exec",
            doc = "Optional node_modules.tar archive produced by npm_lock.",
        ),
        "srcs": attr.label_list(
            allow_files = True,
            mandatory = True,
            doc = "Package source and test files.",
        ),
        "test_args": attr.string_list(
            mandatory = True,
            doc = "Arguments passed to command.",
        ),
        "workdir": attr.string(
            default = "",
            doc = "Repo-relative working directory for the Node package.",
        ),
        "_node": attr.label(
            default = "//bazel:node_bin",
            allow_single_file = True,
            executable = True,
            cfg = "exec",
        ),
    },
)
