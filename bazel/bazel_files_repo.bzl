"""Exposes workspace files to static tests that read the whole tree.

`space_bazel_files` holds MODULE.bazel, BUILD, and .bzl files for the Bazel
guard tests. `space_external_source_inputs` holds what archcheck's
`external_sources` rule reads.

Declared `dev_dependency = True` in `MODULE.bazel` so builds that import SPACE
as a dependency module never evaluate this extension.
"""

_ALWAYS_IGNORED_DIRS = {
    ".git": True,
    "__pycache__": True,
    "node_modules": True,
}

_ROOT_IGNORED_DIRS = {
    ".cache": True,
    ".terraform": True,
    ".venv": True,
    "bazel-bin": True,
    "bazel-out": True,
    "bazel-testlogs": True,
    "dist": True,
    "target": True,
}

def _is_bazel_source(name):
    return name in ("MODULE.bazel", "BUILD.bazel", "BUILD") or name.endswith(".bzl")

def _bazel_files_repo_impl(repository_ctx):
    root = repository_ctx.path(Label("//:Cargo.toml")).dirname
    root_workspace_link = "bazel-" + root.basename
    rel_paths = []
    stack = [("", root)]
    for _ in range(100000):
        if not stack:
            break
        prefix, directory = stack.pop()
        for entry in directory.readdir():
            name = entry.basename
            rel = prefix + "/" + name if prefix else name
            if entry.is_dir:
                if name in _ALWAYS_IGNORED_DIRS:
                    continue
                if prefix == "" and (name in _ROOT_IGNORED_DIRS or name == root_workspace_link):
                    continue
                stack.append((rel, entry))
            elif _is_bazel_source(name):
                rel_paths.append(rel)

    if stack:
        fail("space_bazel_files: directory walk exceeded 100000 directories")

    rel_paths = sorted(rel_paths)
    srcs = ["manifest.txt"]
    for rel in rel_paths:
        dest = "files/" + rel + ".starlark"
        repository_ctx.symlink(root.get_child(rel), dest)
        srcs.append(dest)

    repository_ctx.file("manifest.txt", "\n".join(rel_paths) + "\n")
    src_lines = ['        "{}",'.format(src) for src in srcs]
    repository_ctx.file(
        "BUILD.bazel",
        "\n".join([
            'exports_files(["manifest.txt"], visibility = ["//visibility:public"])',
            "",
            "filegroup(",
            '    name = "all",',
            "    srcs = [",
        ] + src_lines + [
            "    ],",
            '    visibility = ["//visibility:public"],',
            ")",
            "",
        ]),
    )

_bazel_files_repo = repository_rule(
    implementation = _bazel_files_repo_impl,
)

def _is_external_source_input(rel, name):
    # Keep in step with `file_sources` in
    # crates/tools/archcheck/src/external_sources.rs.
    if name == "MODULE.bazel" or name == "Makefile" or name == "Cargo.lock":
        return True
    for suffix in (".MODULE.bazel", ".bzl", ".sh", ".py", ".pkr.hcl"):
        if name.endswith(suffix):
            return True
    if ("Dockerfile" in name or "Containerfile" in name) and not name.endswith(".dockerignore"):
        return True
    return rel.startswith(".github/") and (name.endswith(".yml") or name.endswith(".yaml"))

def _external_source_inputs_repo_impl(repository_ctx):
    # The walk matches `walk` in external_sources.rs, so a new package or
    # directory needs no declaration here.
    root = repository_ctx.path(Label("//:Cargo.toml")).dirname.realpath
    rel_paths = []
    stack = [("", root)]
    for _ in range(100000):
        if not stack:
            break
        prefix, directory = stack.pop()
        for entry in directory.readdir():
            name = entry.basename

            # Symlinks are skipped, Bazel's output links among them.
            if str(entry.realpath) != str(directory) + "/" + name:
                continue
            rel = prefix + "/" + name if prefix else name
            if entry.is_dir:
                hidden = name.startswith(".") and name != ".github"
                if not hidden and name != "target" and name != "node_modules":
                    stack.append((rel, entry))
            elif _is_external_source_input(rel, name):
                rel_paths.append(rel)

    if stack:
        fail("space_external_source_inputs: directory walk exceeded 100000 directories")

    rel_paths = sorted(rel_paths)
    srcs = ["manifest.txt"]
    for rel in rel_paths:
        dest = "files/" + rel
        repository_ctx.symlink(root.get_child(rel), dest)
        srcs.append(dest)

    repository_ctx.file("manifest.txt", "\n".join(rel_paths) + "\n")
    src_lines = ['        "{}",'.format(src) for src in srcs]
    repository_ctx.file(
        "BUILD.bazel",
        "\n".join([
            'exports_files(["manifest.txt"], visibility = ["//visibility:public"])',
            "",
            "filegroup(",
            '    name = "all",',
            "    srcs = [",
        ] + src_lines + [
            "    ],",
            '    visibility = ["//visibility:public"],',
            ")",
            "",
        ]),
    )

_external_source_inputs_repo = repository_rule(
    implementation = _external_source_inputs_repo_impl,
)

def _bazel_files_ext_impl(module_ctx):
    _bazel_files_repo(name = "space_bazel_files")
    _external_source_inputs_repo(name = "space_external_source_inputs")
    return module_ctx.extension_metadata(reproducible = True)

bazel_files = module_extension(
    implementation = _bazel_files_ext_impl,
)
