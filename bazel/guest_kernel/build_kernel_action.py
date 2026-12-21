"""Hermetic Bazel action that builds the Firecracker guest kernel without Docker."""

from __future__ import annotations

import argparse
import os
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

from sysroot import (
    extract_deb_flat_tar,
    relocate_sysroot_elfs,
    rewrite_shebangs,
    sysroot_ld_so,
    sysroot_lib_dirs,
    verify_relocated_elfs,
)

# Commit timestamp of amazonlinux/linux@069c93d2b7bddda87c472453c38c450faf86f999
# (2025-10-13T09:33:26Z), matching `git show -s --format=%ct HEAD` in Dockerfile.
_KERNEL_SOURCE_EPOCH = "1760348006"
_KERNEL_VERSION = "6.1.155"


def _write_executable(path: Path, content: str) -> None:
    path.write_text(content, encoding="utf-8")
    os.chmod(path, 0o755)


def _ensure_symlink(link: Path, target: str) -> None:
    if link.exists() or link.is_symlink():
        return
    link.parent.mkdir(parents=True, exist_ok=True)
    os.symlink(target, link)


def _ensure_sysroot_alternatives(sysroot: Path) -> None:
    """Recreate dpkg update-alternatives links omitted by raw .deb extraction."""
    _ensure_symlink(sysroot / "usr/bin/awk", "mawk")
    _ensure_symlink(sysroot / "usr/bin/cc", "gcc")
    _ensure_symlink(sysroot / "bin/sh", "bash")


def _prepare_toolchain(sysroot: Path, wrapper_bin: Path, work: Path) -> dict[str, str]:
    """Configure relocatable wrappers and strict sysroot-only environment."""
    gcc_bin = sysroot / "usr/bin/gcc-11"
    if not gcc_bin.is_file():
        raise FileNotFoundError(
            f"Expected pinned gcc-11 inside extracted sysroot at {gcc_bin}"
        )

    wrapper_bin.mkdir(parents=True, exist_ok=True)

    native_gcc_dir = sysroot / "usr/lib/gcc/x86_64-linux-gnu/11"
    cross_gcc_dir = sysroot / "usr/lib/gcc-cross/aarch64-linux-gnu/11"

    gcc_wrapper = f"""#!/bin/sh
export GCC_EXEC_PREFIX="{sysroot}/usr/lib/gcc/"
exec "{sysroot}/usr/bin/gcc-11" \\
  --sysroot="{sysroot}" \\
  -B"{native_gcc_dir}/" \\
  -B"{sysroot}/usr/bin/" \\
  "$@"
"""
    for name in ("gcc", "cc", "x86_64-linux-gnu-gcc"):
        _write_executable(wrapper_bin / name, gcc_wrapper)

    cpp_wrapper = f"""#!/bin/sh
export GCC_EXEC_PREFIX="{sysroot}/usr/lib/gcc/"
exec "{sysroot}/usr/bin/cpp-11" \\
  --sysroot="{sysroot}" \\
  -B"{native_gcc_dir}/" \\
  -B"{sysroot}/usr/bin/" \\
  "$@"
"""
    _write_executable(wrapper_bin / "cpp", cpp_wrapper)

    if (sysroot / "usr/bin/aarch64-linux-gnu-gcc-11").is_file():
        cross_wrapper = f"""#!/bin/sh
export GCC_EXEC_PREFIX="{sysroot}/usr/lib/gcc-cross/"
exec "{sysroot}/usr/bin/aarch64-linux-gnu-gcc-11" \\
  -B"{cross_gcc_dir}/" \\
  -B"{sysroot}/usr/aarch64-linux-gnu/bin/" \\
  -B"{sysroot}/usr/bin/" \\
  "$@"
"""
        _write_executable(wrapper_bin / "aarch64-linux-gnu-gcc", cross_wrapper)

    pkg_config_path = ":".join(
        [
            str(sysroot / "usr/lib/x86_64-linux-gnu/pkgconfig"),
            str(sysroot / "usr/share/pkgconfig"),
        ]
    )
    pkg_config_wrapper = f"""#!/bin/sh
export PKG_CONFIG_SYSROOT_DIR="{sysroot}"
export PKG_CONFIG_PATH="{pkg_config_path}"
export PKG_CONFIG_LIBDIR="{pkg_config_path}"
exec "{sysroot}/usr/bin/pkg-config" "$@"
"""
    _write_executable(wrapper_bin / "pkg-config", pkg_config_wrapper)

    # GNU make never imports SHELL from the environment, and Linux's top-level
    # Makefile assigns `CONFIG_SHELL := sh`. Pass both as command-line variables
    # via a PATH-prepended make wrapper (and preserve MAKE= so sub-makes that
    # clear MAKEFLAGS, such as kbuild's tools/ target, keep the sysroot shell).
    bash_bin = str(sysroot / "bin/bash")
    make_wrapper_path = wrapper_bin / "make"
    make_wrapper = f"""#!/bin/sh
exec "{sysroot}/usr/bin/make" \\
  MAKE="{make_wrapper_path}" \\
  SHELL="{bash_bin}" \\
  CONFIG_SHELL="{bash_bin}" \\
  "$@"
"""
    _write_executable(make_wrapper_path, make_wrapper)

    perl_dirs: list[str] = []
    for base in (
        sysroot / "usr/lib/x86_64-linux-gnu/perl",
        sysroot / "usr/share/perl",
    ):
        if base.is_dir():
            for child in sorted(base.iterdir()):
                if child.is_dir():
                    perl_dirs.append(str(child))
    for extra in (
        sysroot / "usr/lib/x86_64-linux-gnu/perl-base",
        sysroot / "usr/share/perl5",
    ):
        if extra.is_dir():
            perl_dirs.append(str(extra))

    rewrite_shebangs(wrapper_bin, sysroot)

    lib_dirs = sysroot_lib_dirs(sysroot)
    ld_so = sysroot_ld_so(sysroot)
    host_ldflags = (
        f"-Wl,--dynamic-linker={ld_so} -Wl,-rpath,{lib_dirs} -Wl,--disable-new-dtags"
    )
    strict_path = f"{wrapper_bin}:{sysroot}/usr/bin:{sysroot}/bin"

    return {
        "PATH": strict_path,
        "HOSTLDFLAGS": host_ldflags,
        "KBUILD_HOSTLDFLAGS": host_ldflags,
        "LIBRARY_PATH": lib_dirs,
        "CPATH": f"{sysroot}/usr/include:{sysroot}/usr/include/x86_64-linux-gnu",
        "BISON_PKGDATADIR": str(sysroot / "usr/share/bison"),
        "M4": str(sysroot / "usr/bin/m4"),
        "PERL5LIB": ":".join(perl_dirs),
        "PYTHONHOME": str(sysroot / "usr"),
        "PKG_CONFIG_SYSROOT_DIR": str(sysroot),
        "PKG_CONFIG_PATH": pkg_config_path,
        "PKG_CONFIG_LIBDIR": pkg_config_path,
        "KCFLAGS": f"-ffile-prefix-map={work}=/build",
        "KBUILD_BUILD_USER": "space",
        "KBUILD_BUILD_HOST": "kernel-builder",
        "KBUILD_BUILD_VERSION": "1",
        "KERNEL_VERSION": _KERNEL_VERSION,
        "LC_ALL": "C",
        "LANG": "C",
        "HOME": str(wrapper_bin.parent),
        "TMPDIR": str(wrapper_bin.parent / "tmp"),
    }


def _verify_make_shell(sysroot: Path, env: dict[str, str], work: Path) -> None:
    """Verify GNU make recipes (including MAKEFLAGS-cleared sub-makes) use sysroot bash."""
    probe_dir = work / "verify-make-shell"
    probe_dir.mkdir(parents=True, exist_ok=True)
    (probe_dir / "Makefile").write_text(
        "CONFIG_SHELL := sh\n"
        "check:\n"
        "\t@printf 'top|%s|%s|%s\\n' '$(SHELL)' '$(CONFIG_SHELL)' \"$$(readlink /proc/$$$$/exe)\"\n"
        "\t@$(MAKE) MAKEFLAGS= -s sub\n"
        "sub:\n"
        "\t@printf 'sub|%s|%s|%s\\n' '$(SHELL)' '$(CONFIG_SHELL)' \"$$(readlink /proc/$$$$/exe)\"\n",
        encoding="utf-8",
    )
    proc = subprocess.run(
        [
            str(sysroot / "bin/bash"),
            "-c",
            'exec make -s -C "$1" check',
            "_",
            str(probe_dir),
        ],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()
        raise RuntimeError(
            f"Make shell verification failed (rc={proc.returncode}): {detail}"
        )
    expected_bash = (sysroot / "bin/bash").resolve()
    lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    if len(lines) != 2:
        raise RuntimeError(
            f"Unexpected make shell verification output: {proc.stdout!r}"
        )
    for label, line in zip(("top", "sub"), lines, strict=True):
        parts = line.split("|")
        if len(parts) != 4 or parts[0] != label:
            raise RuntimeError(f"Malformed make shell verification line: {line!r}")
        shell_var, config_shell_var, proc_exe = parts[1], parts[2], parts[3]
        for field_name, val in (
            ("SHELL", shell_var),
            ("CONFIG_SHELL", config_shell_var),
            ("/proc/$$/exe", proc_exe),
        ):
            if Path(val).resolve() != expected_bash:
                raise RuntimeError(
                    f"Make {label} recipe used {field_name}={val!r}, "
                    f"expected sysroot shell {expected_bash}"
                )


def _extract_kernel_source(tar_path: Path, dest_dir: Path) -> Path:
    dest_dir.mkdir(parents=True, exist_ok=True)
    with tarfile.open(tar_path, mode="r:gz") as tf:
        top_dirs: set[str] = set()
        for member in tf.getmembers():
            first = member.name.split("/", 1)[0]
            if first and first != ".":
                top_dirs.add(first)
        tf.extractall(path=dest_dir, filter="tar")
    if len(top_dirs) != 1:
        raise RuntimeError(
            f"Expected one top-level directory in {tar_path}, found {sorted(top_dirs)}"
        )
    source_root = dest_dir / next(iter(top_dirs))
    # Ensure scripts are executable even if archive umask stripped bits.
    for rel in ("scripts/config", "scripts/kconfig/merge_config.sh"):
        script = source_root / rel
        if script.is_file():
            os.chmod(script, script.stat().st_mode | stat.S_IXUSR)
    return source_root


_REQUIRED_RESOLVED_CONFIGS = (
    "CONFIG_NF_TABLES=y",
    "CONFIG_NF_TABLES_IPV4=y",
    "CONFIG_NF_TABLES_IPV6=y",
    "CONFIG_NF_TABLES_INET=y",
    "CONFIG_NFT_CT=y",
    "CONFIG_NFT_COMPAT=y",
    "CONFIG_NFT_REJECT=y",
    "CONFIG_NFT_REJECT_IPV4=y",
    "CONFIG_NFT_REJECT_IPV6=y",
    "CONFIG_NFT_NAT=y",
    "CONFIG_NFT_MASQ=y",
    "CONFIG_NFT_REDIR=y",
    "CONFIG_IP_NF_RAW=y",
    "CONFIG_IP6_NF_RAW=y",
    "CONFIG_NETFILTER_XT_MATCH_COMMENT=y",
    "CONFIG_NETFILTER_XT_MATCH_MULTIPORT=y",
    "CONFIG_NETFILTER_XT_MATCH_OWNER=y",
    "CONFIG_NETFILTER_XT_MATCH_MARK=y",
    "CONFIG_INIT_STACK_NONE=y",
)


def _verify_resolved_config(config_path: Path) -> None:
    lines = set(config_path.read_text(encoding="utf-8").splitlines())
    missing = [entry for entry in _REQUIRED_RESOLVED_CONFIGS if entry not in lines]
    if missing:
        raise RuntimeError(
            f"Resolved kernel config {config_path} is missing required options: {missing}"
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arch", required=True, choices=("x86_64", "aarch64"))
    parser.add_argument("--toolchain-tar", required=True, type=Path)
    parser.add_argument("--patchelf", required=True, type=Path)
    parser.add_argument("--kernel-source-tar", required=True, type=Path)
    parser.add_argument("--base-config", required=True, type=Path)
    parser.add_argument("--build-script", required=True, type=Path)
    parser.add_argument("--out-vmlinux", required=True, type=Path)
    parser.add_argument("--out-sha256", required=True, type=Path)
    parser.add_argument("--out-config", required=True, type=Path)
    args = parser.parse_args()

    out_vmlinux = args.out_vmlinux.resolve()
    out_sha256 = args.out_sha256.resolve()
    out_config = args.out_config.resolve()
    base_config = args.base_config.resolve()
    build_script = args.build_script.resolve()
    patchelf = args.patchelf.resolve()

    # Stage the extracted sysroot and kernel tree under /tmp rather than inside
    # the Bazel execroot: local processwrapper-sandbox execroot paths often
    # exceed 100 bytes, which pushes relocated `#!<sysroot>/usr/bin/env ...`
    # shebangs past the 127-byte Linux BINPRM_BUF_SIZE limit. All ELF patching
    # and shebang rewrites happen strictly on this scratch copy; nothing
    # patched is a declared output, and KCFLAGS prefix mapping keeps the scratch
    # path out of vmlinux.bin.
    with tempfile.TemporaryDirectory(prefix="space-guest-kernel-") as tmp:
        work = Path(tmp).resolve()
        (work / "tmp").mkdir(parents=True, exist_ok=True)
        sysroot = work / "sysroot"
        wrapper_bin = work / "wrapper-bin"
        out_dir = work / "output"

        extract_deb_flat_tar(args.toolchain_tar.resolve(), sysroot)
        _ensure_sysroot_alternatives(sysroot)
        patched_execs = relocate_sysroot_elfs(sysroot, patchelf)
        verify_relocated_elfs(patched_execs, sysroot)
        rewrite_shebangs(sysroot, sysroot)
        env = _prepare_toolchain(sysroot, wrapper_bin, work)
        _verify_make_shell(sysroot, env, work)

        source_dir = _extract_kernel_source(
            args.kernel_source_tar.resolve(), work / "src"
        )
        rewrite_shebangs(source_dir / "scripts", sysroot)
        timestamp_file = work / "source-date-epoch"
        timestamp_file.write_text(f"{_KERNEL_SOURCE_EPOCH}\n", encoding="utf-8")

        env.update(
            {
                "TARGET_ARCH": args.arch,
                "SOURCE_DIR": str(source_dir),
                "BASE_CONFIG": str(base_config),
                "SOURCE_TIMESTAMP_FILE": str(timestamp_file),
                "OUTPUT_DIR": str(out_dir),
            }
        )

        bash_bin = sysroot / "bin/bash"
        kbuild_log = work / "kbuild.log"
        with kbuild_log.open("wb") as log_fh:
            proc = subprocess.run(
                [str(bash_bin), str(build_script)],
                env=env,
                stdout=log_fh,
                stderr=subprocess.STDOUT,
                check=False,
            )
        if proc.returncode != 0:
            lines = kbuild_log.read_text(encoding="utf-8", errors="replace").splitlines()
            tail = "\n".join(lines[-200:])
            print(
                f"ERROR: guest kernel build ({args.arch}) failed with rc={proc.returncode}; "
                f"last {min(len(lines), 200)} lines of kbuild.log:\n{tail}",
                file=sys.stderr,
            )
            raise subprocess.CalledProcessError(proc.returncode, [str(bash_bin), str(build_script)])

        _verify_resolved_config(out_dir / "config")

        for src, dst in (
            (out_dir / "vmlinux.bin", out_vmlinux),
            (out_dir / "vmlinux.bin.sha256", out_sha256),
            (out_dir / "config", out_config),
        ):
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
