"""Exposes workspace MODULE.bazel, BUILD, and .bzl files for static Bazel guard tests.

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

def _bazel_files_ext_impl(module_ctx):
    _bazel_files_repo(name = "space_bazel_files")
    return module_ctx.extension_metadata(reproducible = True)

bazel_files = module_extension(
    implementation = _bazel_files_ext_impl,
)
