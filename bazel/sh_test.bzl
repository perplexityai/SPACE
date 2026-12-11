"""Thin Bazel-native sh_test helper for SPACE shell regression tests."""

load("@rules_shell//shell:sh_test.bzl", "sh_test")

def _shell_quote(value):
    return "'" + value.replace("'", "'\"'\"'") + "'"

def _sh_test_launcher_impl(ctx):
    script = ctx.actions.declare_file(ctx.label.name + ".sh")
    lines = [
        "#!/usr/bin/env bash",
        "set -euo pipefail",
        'tmp_root="${TEST_TMPDIR:-/tmp}"',
        'mkdir -p "${tmp_root}/home" "${tmp_root}/tmp"',
        'export HOME="${tmp_root}/home"',
        'export TMPDIR="${tmp_root}/tmp"',
        'export XDG_CACHE_HOME="${tmp_root}/cache"',
        'export XDG_CONFIG_HOME="${tmp_root}/config"',
        'export XDG_DATA_HOME="${tmp_root}/data"',
        "unset GIT_CONFIG_COUNT GIT_CONFIG_PARAMETERS",
        'for var in $(compgen -v GIT_CONFIG_KEY_ GIT_CONFIG_VALUE_ || true); do unset "${var}"; done',
        'alias_dir="${tmp_root}/bin"',
        'mkdir -p "${alias_dir}"',
    ]

    for tool_file in ctx.files.tools:
        path = tool_file.short_path
        if path.startswith("../"):
            path = path
        lines.append('ln -sf "$(cd "$(dirname {p})" && pwd)/$(basename {p})" "${{alias_dir}}/$(basename {p})"'.format(
            p = _shell_quote(path),
        ))

    for alias_name, tool_target in ctx.attr.tool_aliases.items():
        tool_file = tool_target.files.to_list()[0]
        lines.append('ln -sf "$(cd "$(dirname {p})" && pwd)/$(basename {p})" "${{alias_dir}}/{name}"'.format(
            p = _shell_quote(tool_file.short_path),
            name = alias_name,
        ))

    if ctx.attr.use_python_toolchain:
        py_bin = ctx.toolchains["@rules_python//python:toolchain_type"].py3_runtime.interpreter.short_path
        lines.append('ln -sf "$(cd "$(dirname {p})" && pwd)/$(basename {p})" "${{alias_dir}}/python3"'.format(
            p = _shell_quote(py_bin),
        ))

    # Deduplicate PATH by canonical directory so tests that symlink every binary
    # on PATH into a scratch dir do not collide on /bin -> /usr/bin.
    lines.extend([
        'raw_path="${alias_dir}:${PATH}"',
        'out_path=""; seen=":"',
        'IFS=":" read -r -a entries <<<"${raw_path}"',
        'for e in "${entries[@]}"; do',
        '  [[ -n "${e}" && "${e}" == /* && -d "${e}" ]] || continue',
        '  c="$(readlink -f "${e}" 2>/dev/null || echo "${e}")"',
        '  if [[ "${seen}" != *":${c}:"* ]]; then seen+="${c}:"; out_path="${out_path:+${out_path}:}${e}"; fi',
        "done",
        'export PATH="${out_path}"',
    ])

    if ctx.attr.init_git_subdir:
        top_dir = ctx.attr.init_git_subdir.split("/")[0]
        lines.extend([
            'src_root="${PWD}"; git_ws="${tmp_root}/git-ws"; rm -rf "${git_ws}"; mkdir -p "${git_ws}"',
            'for e in "${src_root}"/* "${src_root}"/.[!.]*; do',
            '  [[ -e "${e}" ]] || continue; b="$(basename "${e}")"',
            '  if [[ "${{b}}" == {top} ]]; then cp -RL "${{e}}" "${{git_ws}}/${{b}}"; else ln -s "${{e}}" "${{git_ws}}/${{b}}"; fi'.format(top = _shell_quote(top_dir)),
            "done",
            'git -C "${git_ws}" init -q -b main',
            'git -C "${git_ws}" config user.name "SPACE Test"',
            'git -C "${git_ws}" config user.email "test@example.invalid"',
            'git -C "${git_ws}" add -f ' + _shell_quote(ctx.attr.init_git_subdir),
            'git -C "${git_ws}" commit -q -m "initial fixture"',
            'cd "${git_ws}"',
        ])
    elif ctx.attr.deref_subdirs:
        deref_case = "|".join(ctx.attr.deref_subdirs)
        lines.extend([
            'src_root="${PWD}"; deref_ws="${tmp_root}/deref-ws"; rm -rf "${deref_ws}"; mkdir -p "${deref_ws}"',
            'for e in "${src_root}"/* "${src_root}"/.[!.]*; do',
            '  [[ -e "${e}" ]] || continue; b="$(basename "${e}")"',
            '  case "${b}" in',
            "    " + deref_case + ') cp -RL "${e}" "${deref_ws}/${b}"; chmod -R u+w "${deref_ws}/${b}"; find "${deref_ws}/${b}" -type f \\( -name "*.rs" -o -name "*.toml" -o -name "*.proto" \\) -exec chmod a-x {} + ;;',
            '    *) ln -s "${e}" "${deref_ws}/${b}" ;;',
            "  esac",
            "done",
            'cd "${deref_ws}"',
        ])

    lines.append("exec bash " + _shell_quote(ctx.file.src.short_path) + ' "$@"')

    ctx.actions.write(
        output = script,
        content = "\n".join(lines) + "\n",
        is_executable = True,
    )

    runfiles_files = [ctx.file.src] + ctx.files.tools + ctx.files.data
    for tool_target in ctx.attr.tool_aliases.values():
        runfiles_files.extend(tool_target.files.to_list())
    runfiles_deps = [ctx.attr.src] + ctx.attr.tools + ctx.attr.data + list(ctx.attr.tool_aliases.values())
    if ctx.attr.use_python_toolchain:
        py_runtime = ctx.toolchains["@rules_python//python:toolchain_type"].py3_runtime
        runfiles_files.append(py_runtime.interpreter)
        runfiles = ctx.runfiles(files = runfiles_files, transitive_files = py_runtime.files)
    else:
        runfiles = ctx.runfiles(files = runfiles_files)
    for dep in runfiles_deps:
        runfiles = runfiles.merge(dep[DefaultInfo].default_runfiles)

    return [DefaultInfo(executable = script, runfiles = runfiles)]

_sh_env_test = rule(
    implementation = _sh_test_launcher_impl,
    test = True,
    attrs = {
        "data": attr.label_list(allow_files = True),
        "deref_subdirs": attr.string_list(),
        "init_git_subdir": attr.string(),
        "src": attr.label(allow_single_file = True, mandatory = True),
        "tool_aliases": attr.string_keyed_label_dict(allow_files = True),
        "tools": attr.label_list(allow_files = True),
        "use_python_toolchain": attr.bool(),
    },
    toolchains = ["@rules_python//python:toolchain_type"],
)

def space_sh_test(
        name,
        src,
        data = None,
        tools = None,
        tool_aliases = None,
        use_python_toolchain = False,
        init_git_subdir = "",
        deref_subdirs = None,
        non_executable = False,
        tags = None,
        timeout = "short"):
    """Declare a Bazel shell test, using bare sh_test when no launcher setup is needed.

    Args:
      name: Target name.
      src: Package-relative shell test script (e.g. "test-foo.sh").
      data: Runtime data targets.
      tools: Executable targets to expose on PATH by basename.
      tool_aliases: Map of PATH basename -> executable target.
      use_python_toolchain: Whether to expose Bazel's hermetic python3 on PATH.
      init_git_subdir: Subdirectory to stage into a scratch git repo.
      deref_subdirs: Top-level directories to dereference from runfiles symlinks.
      non_executable: Whether src lacks +x and must be invoked via `bash`.
      tags: Bazel test tags.
      timeout: Bazel test timeout.
    """
    all_data = list(data or [])
    if not tools and not tool_aliases and not use_python_toolchain and not init_git_subdir and not deref_subdirs and not non_executable:
        sh_test(
            name = name,
            srcs = [src],
            data = all_data,
            tags = list(tags or []),
            timeout = timeout,
        )
        return

    _sh_env_test(
        name = name,
        src = src,
        data = all_data,
        tools = list(tools or []),
        tool_aliases = dict(tool_aliases or {}),
        use_python_toolchain = use_python_toolchain,
        init_git_subdir = init_git_subdir,
        deref_subdirs = list(deref_subdirs or []),
        tags = list(tags or []),
        timeout = timeout,
    )
