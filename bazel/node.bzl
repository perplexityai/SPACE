"""Bazel-native Starlark rules for Node.js tests, TypeScript checks, and Next.js builds."""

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
export NEXT_TELEMETRY_DISABLED=1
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
            default = "@node_linux_x86_64//:bin/node",
            allow_single_file = True,
            executable = True,
            cfg = "exec",
        ),
    },
)

def _next_build_impl(ctx):
    node_bin = ctx.executable._node
    nm_tar = ctx.file.node_modules
    out_tar = ctx.outputs.out
    workdir = ctx.attr.workdir

    manifest = ctx.actions.declare_file(ctx.label.name + ".inputs.manifest")
    ctx.actions.write(
        output = manifest,
        content = "\n".join(sorted([f.path for f in ctx.files.srcs])) + "\n",
    )

    script = """
set -euo pipefail
SRC_ROOT="$PWD"
TMP_ROOT="$(mktemp -d)"
cleanup() {{ chmod -R u+w "$TMP_ROOT" 2>/dev/null || true; rm -rf "$TMP_ROOT" 2>/dev/null || true; }}
trap cleanup EXIT

WORK_ROOT="$TMP_ROOT/work"
PKG_DIR="$WORK_ROOT/{workdir}"
HOME_DIR="$TMP_ROOT/home"
mkdir -p "$PKG_DIR" "$HOME_DIR"

while IFS= read -r rel; do
  [[ -n "$rel" ]] || continue
  mkdir -p "$WORK_ROOT/$(dirname "$rel")"
  cp -RL "$SRC_ROOT/$rel" "$WORK_ROOT/$rel"
done < "{manifest}"
chmod -R u+w "$WORK_ROOT"
tar -xf "$SRC_ROOT/{nm_tar}" -C "$PKG_DIR"

NODE_DIR="$(cd "$(dirname "$SRC_ROOT/{node_bin}")" && pwd)"
export HOME="$HOME_DIR"
export NEXT_TELEMETRY_DISABLED=1
export PATH="$PKG_DIR/node_modules/.bin:$NODE_DIR:$PATH"

(cd "$PKG_DIR" && next build)
if tar --version 2>/dev/null | grep -qi gnu; then
  tar --sort=name --mtime='UTC 1970-01-01' --owner=0 --group=0 --numeric-owner -cf "$SRC_ROOT/{out_tar}" -C "$PKG_DIR/.next" .
else
  tar -cf "$SRC_ROOT/{out_tar}" -C "$PKG_DIR/.next" .
fi
""".format(
        workdir = workdir,
        manifest = manifest.path,
        nm_tar = nm_tar.path,
        node_bin = node_bin.path,
        out_tar = out_tar.path,
    )

    ctx.actions.run_shell(
        inputs = depset(ctx.files.srcs + [nm_tar, manifest]),
        tools = [node_bin],
        outputs = [out_tar],
        command = script,
        mnemonic = "NextBuild",
        progress_message = "Building Next.js app %{label}",
        use_default_shell_env = True,
    )

    return [DefaultInfo(files = depset([out_tar]))]

next_build = rule(
    implementation = _next_build_impl,
    attrs = {
        "node_modules": attr.label(
            allow_single_file = [".tar"],
            mandatory = True,
        ),
        "out": attr.output(mandatory = True),
        "srcs": attr.label_list(
            allow_files = True,
            mandatory = True,
        ),
        "workdir": attr.string(mandatory = True),
        "_node": attr.label(
            default = "@node_linux_x86_64//:bin/node",
            allow_single_file = True,
            executable = True,
            cfg = "exec",
        ),
    },
)
