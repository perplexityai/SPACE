"""Hermetic npm node_modules repository rule backed directly by package-lock.json.

Reads npm lockfileVersion 2/3 package-lock.json files without requiring a second
lockfile, downloads each package tarball in parallel with SRI integrity checking,
wires node_modules/.bin symlinks, and packs node_modules into a deterministic
node_modules.tar archive for fast sandbox and RBE transport.
"""

def _matches_platform(allowed, current):
    """Return True if an npm os/cpu/libc constraint list matches current."""
    if not allowed:
        return True
    positives = [item for item in allowed if not item.startswith("!")]
    negatives = [item[1:] for item in allowed if item.startswith("!")]
    if current in negatives:
        return False
    if positives and current not in positives:
        return False
    return True

def _bin_dir_and_rel_target(pkg_path, bin_rel):
    """Compute (bin_dir, symlink_target) for a package's bin entry."""
    marker = "node_modules/"
    idx = pkg_path.rfind(marker)
    if idx < 0:
        fail("Unexpected package path without node_modules/: %s" % pkg_path)
    nm_root = pkg_path[:idx + len(marker)]
    pkg_rel = pkg_path[idx + len(marker):]
    clean_bin = bin_rel[2:] if bin_rel.startswith("./") else bin_rel
    return nm_root + ".bin", "../" + pkg_rel + "/" + clean_bin

def _npm_lock_repo_impl(repository_ctx):
    lockfile_content = repository_ctx.read(repository_ctx.attr.lockfile)
    data = json.decode(lockfile_content)
    packages = data.get("packages", {})
    if not packages:
        fail("No 'packages' map found in %s (expected npm lockfileVersion 2 or 3)" % repository_ctx.attr.lockfile)

    target_os = repository_ctx.attr.os
    target_cpu = repository_ctx.attr.cpu
    target_libc = repository_ctx.attr.libc

    pending = []
    extract_entries = []
    bin_entries = []
    idx = 0

    for pkg_path in sorted(packages.keys()):
        if not pkg_path:
            continue
        pkg = packages[pkg_path]
        if pkg.get("link"):
            continue
        if not _matches_platform(pkg.get("os"), target_os):
            continue
        if not _matches_platform(pkg.get("cpu"), target_cpu):
            continue
        if not _matches_platform(pkg.get("libc"), target_libc):
            continue

        resolved = pkg.get("resolved")
        integrity = pkg.get("integrity")
        if not resolved or not integrity:
            fail("Package %s in %s is missing 'resolved' or 'integrity'" % (pkg_path, repository_ctx.attr.lockfile))

        tar_path = "_tarballs/%d.tgz" % idx
        idx += 1
        pending.append(
            repository_ctx.download(
                url = resolved,
                integrity = integrity,
                output = tar_path,
                block = False,
            ),
        )
        extract_entries.append((tar_path, pkg_path))

        bins = pkg.get("bin")
        if type(bins) == "dict":
            for bin_name in sorted(bins.keys()):
                bin_entries.append((pkg_path, bin_name, bins[bin_name]))
        elif type(bins) == "string":
            bin_name = pkg_path.split("/")[-1]
            bin_entries.append((pkg_path, bin_name, bins))

    for download in pending:
        download.wait()

    # Extract downloaded tarballs into their lockfile node_modules paths and wire .bin symlinks.
    setup_commands = ["mkdir -p node_modules"]
    for tar_path, pkg_path in extract_entries:
        q_pkg = pkg_path.replace("'", "'\\''")
        q_tar = tar_path.replace("'", "'\\''")
        setup_commands.append("mkdir -p '%s' && tar -xzf '%s' -C '%s' --strip-components=1" % (q_pkg, q_tar, q_pkg))
    setup_commands.append("rm -rf _tarballs")
    for pkg_path, bin_name, bin_rel in bin_entries:
        clean_bin = bin_rel[2:] if bin_rel.startswith("./") else bin_rel
        bin_dir, rel_target = _bin_dir_and_rel_target(pkg_path, clean_bin)
        target_file = pkg_path + "/" + clean_bin
        setup_commands.append("chmod +x '%s' 2>/dev/null || true" % target_file.replace("'", "'\\''"))
        setup_commands.append("mkdir -p '%s'" % bin_dir.replace("'", "'\\''"))
        setup_commands.append(
            "ln -sf '%s' '%s/%s'" % (
                rel_target.replace("'", "'\\''"),
                bin_dir.replace("'", "'\\''"),
                bin_name.replace("'", "'\\''"),
            ),
        )

    res = repository_ctx.execute(["bash", "-euo", "pipefail", "-c", "\n".join(setup_commands)])
    if res.return_code != 0:
        fail("Failed to unpack npm tarballs: %s\n%s" % (res.stdout, res.stderr))

    # Pack node_modules into a deterministic uncompressed tar for fast,
    # filename-safe transport into Bazel sandboxes and RBE workers.
    tar_script = """
set -euo pipefail
if tar --version 2>/dev/null | grep -qi gnu; then
  tar --sort=name --mtime='UTC 1970-01-01' --owner=0 --group=0 --numeric-owner -cf node_modules.tar node_modules
else
  tar -cf node_modules.tar node_modules
fi
rm -rf node_modules
"""
    tar_res = repository_ctx.execute(["bash", "-c", tar_script])
    if tar_res.return_code != 0:
        fail("Failed to archive node_modules: %s\n%s" % (tar_res.stdout, tar_res.stderr))

    repository_ctx.file(
        "BUILD.bazel",
        content = """\
exports_files(["node_modules.tar"])
""",
        executable = False,
    )

_npm_lock_repo = repository_rule(
    implementation = _npm_lock_repo_impl,
    attrs = {
        "cpu": attr.string(default = "x64"),
        "libc": attr.string(default = "glibc"),
        "lockfile": attr.label(allow_single_file = True, mandatory = True),
        "os": attr.string(default = "linux"),
    },
)

_PLATFORMS = (
    ("linux_x86_64", "linux", "x64", "glibc", "@platforms//os:linux", "@platforms//cpu:x86_64"),
    ("linux_aarch64", "linux", "arm64", "glibc", "@platforms//os:linux", "@platforms//cpu:aarch64"),
    ("darwin_arm64", "darwin", "arm64", "", "@platforms//os:osx", "@platforms//cpu:arm64"),
    ("darwin_x86_64", "darwin", "x64", "", "@platforms//os:osx", "@platforms//cpu:x86_64"),
)

def _npm_lock_hub_repo_impl(repository_ctx):
    base_name = repository_ctx.attr.base_name
    config_settings = []
    actual_entries = []
    compat_entries = []
    for suffix, _, _, _, os_constraint, cpu_constraint in _PLATFORMS:
        config_settings.append("""\
config_setting(
    name = "{suffix}",
    constraint_values = [
        "{os_constraint}",
        "{cpu_constraint}",
    ],
)""".format(
            suffix = suffix,
            os_constraint = os_constraint,
            cpu_constraint = cpu_constraint,
        ))
        actual_entries.append('        ":{suffix}": "@{base}_{suffix}//:node_modules.tar",'.format(
            suffix = suffix,
            base = base_name,
        ))
        compat_entries.append('        ":{suffix}": [],'.format(suffix = suffix))

    actual_entries.append('        "//conditions:default": "@{base}_linux_x86_64//:node_modules.tar",'.format(
        base = base_name,
    ))
    compat_entries.append('        "//conditions:default": ["@platforms//:incompatible"],')

    build_content = "\n\n".join(config_settings) + """

alias(
    name = "node_modules.tar",
    actual = select({{
{actual}
    }}),
    target_compatible_with = select({{
{compat}
    }}),
    visibility = ["//visibility:public"],
)
""".format(
        actual = "\n".join(actual_entries),
        compat = "\n".join(compat_entries),
    )

    repository_ctx.file("BUILD.bazel", content = build_content, executable = False)

_npm_lock_hub_repo = repository_rule(
    implementation = _npm_lock_hub_repo_impl,
    attrs = {
        "base_name": attr.string(mandatory = True),
    },
)

_lockfile_tag = tag_class(
    attrs = {
        "lockfile": attr.label(allow_single_file = True, mandatory = True),
        "name": attr.string(mandatory = True),
    },
)

def _npm_lock_ext_impl(module_ctx):
    for mod in module_ctx.modules:
        for tag in mod.tags.lockfile:
            for suffix, target_os, target_cpu, target_libc, _, _ in _PLATFORMS:
                _npm_lock_repo(
                    name = "%s_%s" % (tag.name, suffix),
                    lockfile = tag.lockfile,
                    os = target_os,
                    cpu = target_cpu,
                    libc = target_libc,
                )
            _npm_lock_hub_repo(
                name = tag.name,
                base_name = tag.name,
            )

npm_lock = module_extension(
    implementation = _npm_lock_ext_impl,
    tag_classes = {
        "lockfile": _lockfile_tag,
    },
)
