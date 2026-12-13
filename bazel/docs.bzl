"""Bazel-native Starlark rules for the SPACE Guide, API Reference, and Docs Site."""

_PY_TOOLCHAIN = "@rules_python//python:toolchain_type"

# Stages the exact declared repo_inputs into a writable workspace and creates a
# deterministic synthetic git commit so docs/book/build.py, docs/api/build.mjs,
# docs/site/build.py, and docs/book/test.py observe identical commit SHAs.
_GIT_STAGE_FUNC = """
stage_repo_git() {
  local src_root="$1"
  local manifest="$2"
  local work_dir="$3"
  local home_dir="$4"

  mkdir -p "$work_dir" "$home_dir"
  while IFS= read -r rel; do
    [[ -n "$rel" ]] || continue
    mkdir -p "$work_dir/$(dirname "$rel")"
    cp -RL "$src_root/$rel" "$work_dir/$rel"
  done < "$manifest"
  chmod -R u+w "$work_dir"

  unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_COMMON_DIR GIT_CONFIG_PARAMETERS GIT_CONFIG_COUNT
  for var in $(compgen -v GIT_CONFIG_KEY_ GIT_CONFIG_VALUE_ || true); do
    unset "$var"
  done

  export HOME="$home_dir"
  export PYTHONDONTWRITEBYTECODE=1
  unset PYTHONSAFEPATH

  (
    cd "$work_dir"
    git init -q
    git config user.name "SPACE Docs"
    git config user.email "docs@space.local"
    git config core.autocrlf false
    git config gc.auto 0
    git config maintenance.auto false
    mkdir -p .git/info
    printf 'target/\\ndocs/api/node_modules/\\n**/__pycache__/\\n' >> .git/info/exclude
    git -c gc.auto=0 -c maintenance.auto=false add -A
    GIT_AUTHOR_DATE="2026-01-01T00:00:00Z" \\
      GIT_COMMITTER_DATE="2026-01-01T00:00:00Z" \\
      git -c gc.auto=0 -c maintenance.auto=false commit -q -m "bazel docs snapshot"
  )
}

pack_tar() {
  local rel_dir="$1"
  local dest="$2"
  if tar --version 2>/dev/null | grep -qi gnu; then
    tar --sort=name --mtime='UTC 1970-01-01' --owner=0 --group=0 --numeric-owner -cf "$dest" -C "$rel_dir" .
  else
    tar -cf "$dest" -C "$rel_dir" .
  fi
}
"""

def _write_manifest(ctx, name, files, use_short_path = False):
    manifest = ctx.actions.declare_file(name + ".inputs.manifest")
    paths = sorted(depset([
        f.short_path if use_short_path else f.path
        for f in files
    ]).to_list())
    ctx.actions.write(
        output = manifest,
        content = "\n".join(paths) + "\n",
    )
    return manifest

def _docs_mermaid_bundle_impl(ctx):
    node_bin = ctx.executable._node
    nm_tar = ctx.file.node_modules
    out_js = ctx.actions.declare_file("diagram/mermaid.min.js")
    out_licenses = ctx.actions.declare_file("diagram/MERMAID-LICENSES.txt")
    out_meta = ctx.actions.declare_file("diagram/metafile.json")

    manifest = _write_manifest(ctx, ctx.label.name, ctx.files.srcs)

    script = """
set -euo pipefail
SRC_ROOT="$PWD"
TMP_ROOT="$(mktemp -d)"
cleanup() {{ chmod -R u+w "$TMP_ROOT" 2>/dev/null || true; rm -rf "$TMP_ROOT" 2>/dev/null || true; }}
trap cleanup EXIT

WORK_DIR="$TMP_ROOT/repo"
mkdir -p "$WORK_DIR/docs/api" "$WORK_DIR/target/docs/diagram"
while IFS= read -r rel; do
  [[ -n "$rel" ]] || continue
  mkdir -p "$WORK_DIR/$(dirname "$rel")"
  cp -RL "$SRC_ROOT/$rel" "$WORK_DIR/$rel"
done < "{manifest}"
chmod -R u+w "$WORK_DIR"
tar -xf "$SRC_ROOT/{nm_tar}" -C "$WORK_DIR/docs/api"

(cd "$WORK_DIR" && "$SRC_ROOT/{node_bin}" docs/book/bundle-mermaid.mjs)
cp "$WORK_DIR/target/docs/diagram/mermaid.min.js" "$SRC_ROOT/{out_js}"
cp "$WORK_DIR/target/docs/diagram/MERMAID-LICENSES.txt" "$SRC_ROOT/{out_licenses}"
cp "$WORK_DIR/target/docs/diagram/metafile.json" "$SRC_ROOT/{out_meta}"
""".format(
        manifest = manifest.path,
        nm_tar = nm_tar.path,
        node_bin = node_bin.path,
        out_js = out_js.path,
        out_licenses = out_licenses.path,
        out_meta = out_meta.path,
    )

    ctx.actions.run_shell(
        inputs = depset(ctx.files.srcs + [nm_tar, manifest]),
        tools = [node_bin],
        outputs = [out_js, out_licenses, out_meta],
        command = script,
        mnemonic = "DocsMermaidBundle",
        progress_message = "Bundling offline Mermaid diagram runtime %{label}",
    )

    return [DefaultInfo(files = depset([out_js, out_licenses, out_meta]))]

docs_mermaid_bundle = rule(
    implementation = _docs_mermaid_bundle_impl,
    attrs = {
        "node_modules": attr.label(
            allow_single_file = [".tar"],
            cfg = "exec",
            mandatory = True,
        ),
        "srcs": attr.label_list(
            allow_files = True,
            mandatory = True,
        ),
        "_node": attr.label(
            default = "//bazel:node_bin",
            allow_single_file = True,
            executable = True,
            cfg = "exec",
        ),
    },
)

def _docs_guide_impl(ctx):
    py_runtime = ctx.toolchains[_PY_TOOLCHAIN].py3_runtime
    mdbook_bin = ctx.executable._mdbook
    nm_tar = ctx.file.node_modules
    out_tar = ctx.outputs.out
    manifest = _write_manifest(ctx, ctx.label.name, ctx.files.repo_inputs)
    diagram_files = ctx.files.mermaid_bundle

    copy_diagrams = "\n".join([
        'cp "$SRC_ROOT/%s" "$WORK_DIR/target/docs/diagram/%s"' % (f.path, f.basename)
        for f in diagram_files
    ])

    script = """
set -euo pipefail
{helpers}
SRC_ROOT="$PWD"
TMP_ROOT="$(mktemp -d)"
cleanup() {{ chmod -R u+w "$TMP_ROOT" 2>/dev/null || true; rm -rf "$TMP_ROOT" 2>/dev/null || true; }}
trap cleanup EXIT

WORK_DIR="$TMP_ROOT/repo"
stage_repo_git "$SRC_ROOT" "$SRC_ROOT/{manifest}" "$WORK_DIR" "$TMP_ROOT/home"

tar -xf "$SRC_ROOT/{nm_tar}" -C "$WORK_DIR/docs/api"
mkdir -p "$WORK_DIR/target/docs/diagram"
{copy_diagrams}

PYTHON_BIN="$SRC_ROOT/{python_bin}"
MDBOOK_DIR="$(cd "$(dirname "$SRC_ROOT/{mdbook_bin}")" && pwd)"
PYTHON_DIR="$(cd "$(dirname "$PYTHON_BIN")" && pwd)"
export PATH="$MDBOOK_DIR:$PYTHON_DIR:$PATH"

(cd "$WORK_DIR" && "$PYTHON_BIN" docs/book/build.py)
pack_tar "$WORK_DIR/target/docs/guide" "$SRC_ROOT/{out_tar}"
""".format(
        helpers = _GIT_STAGE_FUNC,
        manifest = manifest.path,
        nm_tar = nm_tar.path,
        copy_diagrams = copy_diagrams,
        python_bin = py_runtime.interpreter.path,
        mdbook_bin = mdbook_bin.path,
        out_tar = out_tar.path,
    )

    ctx.actions.run_shell(
        inputs = depset(
            ctx.files.repo_inputs + diagram_files + [nm_tar, manifest],
        ),
        tools = depset(
            [mdbook_bin, py_runtime.interpreter],
            transitive = [py_runtime.files],
        ),
        outputs = [out_tar],
        command = script,
        mnemonic = "DocsGuideBuild",
        progress_message = "Building SPACE Guide %{label}",
    )

    return [DefaultInfo(files = depset([out_tar]))]

docs_guide = rule(
    implementation = _docs_guide_impl,
    toolchains = [_PY_TOOLCHAIN],
    attrs = {
        "mermaid_bundle": attr.label(mandatory = True),
        "node_modules": attr.label(
            allow_single_file = [".tar"],
            cfg = "exec",
            mandatory = True,
        ),
        "out": attr.output(mandatory = True),
        "repo_inputs": attr.label_list(
            allow_files = True,
            mandatory = True,
        ),
        "_mdbook": attr.label(
            default = "//bazel:mdbook_bin",
            allow_single_file = True,
            executable = True,
            cfg = "exec",
        ),
    },
)

def _docs_api_reference_impl(ctx):
    py_runtime = ctx.toolchains[_PY_TOOLCHAIN].py3_runtime
    node_bin = ctx.executable._node
    nm_tar = ctx.file.node_modules
    openapi_spec = ctx.file.openapi_spec
    out_tar = ctx.outputs.out
    manifest = _write_manifest(ctx, ctx.label.name, ctx.files.repo_inputs)

    script = """
set -euo pipefail
{helpers}
SRC_ROOT="$PWD"
TMP_ROOT="$(mktemp -d)"
cleanup() {{ chmod -R u+w "$TMP_ROOT" 2>/dev/null || true; rm -rf "$TMP_ROOT" 2>/dev/null || true; }}
trap cleanup EXIT

WORK_DIR="$TMP_ROOT/repo"
stage_repo_git "$SRC_ROOT" "$SRC_ROOT/{manifest}" "$WORK_DIR" "$TMP_ROOT/home"
tar -xf "$SRC_ROOT/{nm_tar}" -C "$WORK_DIR/docs/api"

PYTHON_BIN="$SRC_ROOT/{python_bin}"
NODE_BIN="$SRC_ROOT/{node_bin}"
SHIM_BIN="$TMP_ROOT/bin"
mkdir -p "$SHIM_BIN"
ln -sf "$PYTHON_BIN" "$SHIM_BIN/python3"
export PATH="$SHIM_BIN:$(cd "$(dirname "$NODE_BIN")" && pwd):$(cd "$(dirname "$PYTHON_BIN")" && pwd):$PATH"

(cd "$WORK_DIR" && "$NODE_BIN" docs/api/build.mjs "$SRC_ROOT/{openapi_spec}")
pack_tar "$WORK_DIR/target/docs/api" "$SRC_ROOT/{out_tar}"
""".format(
        helpers = _GIT_STAGE_FUNC,
        manifest = manifest.path,
        nm_tar = nm_tar.path,
        python_bin = py_runtime.interpreter.path,
        node_bin = node_bin.path,
        openapi_spec = openapi_spec.path,
        out_tar = out_tar.path,
    )

    ctx.actions.run_shell(
        inputs = depset(ctx.files.repo_inputs + [nm_tar, openapi_spec, manifest]),
        tools = depset(
            [node_bin, py_runtime.interpreter],
            transitive = [py_runtime.files],
        ),
        outputs = [out_tar],
        command = script,
        mnemonic = "DocsApiReferenceBuild",
        progress_message = "Building SPACE API Reference %{label}",
    )

    return [DefaultInfo(files = depset([out_tar]))]

docs_api_reference = rule(
    implementation = _docs_api_reference_impl,
    toolchains = [_PY_TOOLCHAIN],
    attrs = {
        "node_modules": attr.label(
            allow_single_file = [".tar"],
            cfg = "exec",
            mandatory = True,
        ),
        "openapi_spec": attr.label(
            allow_single_file = [".json"],
            mandatory = True,
        ),
        "out": attr.output(mandatory = True),
        "repo_inputs": attr.label_list(
            allow_files = True,
            mandatory = True,
        ),
        "_node": attr.label(
            default = "//bazel:node_bin",
            allow_single_file = True,
            executable = True,
            cfg = "exec",
        ),
    },
)

def _docs_site_impl(ctx):
    py_runtime = ctx.toolchains[_PY_TOOLCHAIN].py3_runtime
    guide_tar = ctx.file.guide
    api_tar = ctx.file.api_reference
    out_tar = ctx.outputs.out
    manifest = _write_manifest(ctx, ctx.label.name, ctx.files.repo_inputs)

    script = """
set -euo pipefail
{helpers}
SRC_ROOT="$PWD"
TMP_ROOT="$(mktemp -d)"
cleanup() {{ chmod -R u+w "$TMP_ROOT" 2>/dev/null || true; rm -rf "$TMP_ROOT" 2>/dev/null || true; }}
trap cleanup EXIT

WORK_DIR="$TMP_ROOT/repo"
stage_repo_git "$SRC_ROOT" "$SRC_ROOT/{manifest}" "$WORK_DIR" "$TMP_ROOT/home"

mkdir -p "$WORK_DIR/target/docs/guide" "$WORK_DIR/target/docs/api"
tar -xf "$SRC_ROOT/{guide_tar}" -C "$WORK_DIR/target/docs/guide"
tar -xf "$SRC_ROOT/{api_tar}" -C "$WORK_DIR/target/docs/api"

PYTHON_BIN="$SRC_ROOT/{python_bin}"
export PATH="$(cd "$(dirname "$PYTHON_BIN")" && pwd):$PATH"

COMMIT="$(git -C "$WORK_DIR" rev-parse HEAD)"
(cd "$WORK_DIR" && "$PYTHON_BIN" docs/site/build.py "$COMMIT")
pack_tar "$WORK_DIR/target/docs/site" "$SRC_ROOT/{out_tar}"
""".format(
        helpers = _GIT_STAGE_FUNC,
        manifest = manifest.path,
        guide_tar = guide_tar.path,
        api_tar = api_tar.path,
        python_bin = py_runtime.interpreter.path,
        out_tar = out_tar.path,
    )

    ctx.actions.run_shell(
        inputs = depset(ctx.files.repo_inputs + [guide_tar, api_tar, manifest]),
        tools = depset(
            [py_runtime.interpreter],
            transitive = [py_runtime.files],
        ),
        outputs = [out_tar],
        command = script,
        mnemonic = "DocsSiteAssemble",
        progress_message = "Assembling SPACE documentation site %{label}",
    )

    return [DefaultInfo(files = depset([out_tar]))]

docs_site = rule(
    implementation = _docs_site_impl,
    toolchains = [_PY_TOOLCHAIN],
    attrs = {
        "api_reference": attr.label(
            allow_single_file = [".tar"],
            mandatory = True,
        ),
        "guide": attr.label(
            allow_single_file = [".tar"],
            mandatory = True,
        ),
        "out": attr.output(mandatory = True),
        "repo_inputs": attr.label_list(
            allow_files = True,
            mandatory = True,
        ),
    },
)

def _docs_guide_test_impl(ctx):
    py_runtime = ctx.toolchains[_PY_TOOLCHAIN].py3_runtime
    node_bin = ctx.executable._node
    mdbook_bin = ctx.executable._mdbook
    guide_tar = ctx.file.guide
    nm_tar = ctx.file.node_modules
    diagram_files = ctx.files.mermaid_bundle

    manifest = _write_manifest(ctx, ctx.label.name, ctx.files.repo_inputs, use_short_path = True)
    test_script = ctx.actions.declare_file(ctx.label.name + "_test.sh")

    copy_diagrams = "\n".join([
        'cp "$SRC_ROOT/%s" "$WORK_DIR/target/docs/diagram/%s"' % (f.short_path, f.basename)
        for f in diagram_files
    ])

    content = """#!/usr/bin/env bash
set -euo pipefail
{helpers}
SRC_ROOT="$PWD"
TMP_ROOT="${{TEST_TMPDIR}}/docs-guide-test"
rm -rf "$TMP_ROOT"
mkdir -p "$TMP_ROOT"

WORK_DIR="$TMP_ROOT/repo"
stage_repo_git "$SRC_ROOT" "$SRC_ROOT/{manifest}" "$WORK_DIR" "$TMP_ROOT/home"

tar -xf "$SRC_ROOT/{nm_tar}" -C "$WORK_DIR/docs/api"
mkdir -p "$WORK_DIR/target/docs/guide" "$WORK_DIR/target/docs/diagram"
tar -xf "$SRC_ROOT/{guide_tar}" -C "$WORK_DIR/target/docs/guide"
{copy_diagrams}

PYTHON_BIN="$SRC_ROOT/{python_bin}"
NODE_DIR="$(cd "$(dirname "$SRC_ROOT/{node_bin}")" && pwd)"
MDBOOK_DIR="$(cd "$(dirname "$SRC_ROOT/{mdbook_bin}")" && pwd)"
PYTHON_DIR="$(cd "$(dirname "$PYTHON_BIN")" && pwd)"
export PATH="$MDBOOK_DIR:$NODE_DIR:$PYTHON_DIR:$PATH"

cd "$WORK_DIR"
exec "$PYTHON_BIN" docs/book/test.py "$@"
""".format(
        helpers = _GIT_STAGE_FUNC,
        manifest = manifest.short_path,
        nm_tar = nm_tar.short_path,
        guide_tar = guide_tar.short_path,
        copy_diagrams = copy_diagrams,
        python_bin = py_runtime.interpreter.short_path,
        node_bin = node_bin.short_path,
        mdbook_bin = mdbook_bin.short_path,
    )

    ctx.actions.write(
        output = test_script,
        content = content,
        is_executable = True,
    )

    runfiles = ctx.runfiles(
        files = ctx.files.repo_inputs + diagram_files + ctx.files._npm_files + [
            guide_tar,
            nm_tar,
            manifest,
            node_bin,
            mdbook_bin,
            py_runtime.interpreter,
        ],
        transitive_files = py_runtime.files,
    )

    return [
        DefaultInfo(
            executable = test_script,
            runfiles = runfiles,
        ),
    ]

docs_guide_test = rule(
    implementation = _docs_guide_test_impl,
    test = True,
    toolchains = [_PY_TOOLCHAIN],
    attrs = {
        "guide": attr.label(
            allow_single_file = [".tar"],
            mandatory = True,
        ),
        "mermaid_bundle": attr.label(mandatory = True),
        "node_modules": attr.label(
            allow_single_file = [".tar"],
            cfg = "exec",
            mandatory = True,
        ),
        "repo_inputs": attr.label_list(
            allow_files = True,
            mandatory = True,
        ),
        "_mdbook": attr.label(
            default = "//bazel:mdbook_bin",
            allow_single_file = True,
            executable = True,
            cfg = "exec",
        ),
        "_node": attr.label(
            default = "//bazel:node_bin",
            allow_single_file = True,
            executable = True,
            cfg = "exec",
        ),
        "_npm_files": attr.label(
            default = "//bazel:npm_files",
            allow_files = True,
            cfg = "exec",
        ),
    },
)
