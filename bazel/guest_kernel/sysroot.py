"""Extract and relocate a rules_distroless apt flat tarball into a hermetic sysroot."""

from __future__ import annotations

import os
import shutil
import stat
import struct
import subprocess
import tarfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

_ELF_MAGIC = b"\x7fELF"
_ELFCLASS64 = 2
_ELFDATA2LSB = 1
_ET_EXEC = 2
_ET_DYN = 3
_EM_X86_64 = 62
_PT_DYNAMIC = 2
_PT_INTERP = 3

# Linux kernels prior to 5.1 enforce BINPRM_BUF_SIZE=128 bytes including the
# trailing NUL/newline, leaving 127 usable bytes for the `#!...` line.
MAX_SHEBANG_BYTES = 127


def _safe_dest(root: Path, member_name: str) -> Path:
    rel = Path(os.path.normpath(member_name.lstrip("/")))
    if rel.is_absolute() or ".." in rel.parts:
        raise ValueError(f"Unsafe tar member path: {member_name!r}")
    return root / rel


def _unlink_if_exists(path: Path) -> None:
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return
    if stat.S_ISDIR(st.st_mode):
        shutil.rmtree(path)
    else:
        path.unlink()


def extract_deb_flat_tar(tar_path: Path, sysroot: Path) -> None:
    """Extract a rules_distroless :flat tarball into sysroot with relative symlinks."""
    sysroot = sysroot.resolve()
    sysroot.mkdir(parents=True, exist_ok=True)

    deferred_hardlinks: list[tuple[Path, Path]] = []

    with tarfile.open(tar_path, mode="r:*") as tf:
        for member in tf.getmembers():
            name = member.name.lstrip("./")
            if not name or name == ".":
                continue
            dest = _safe_dest(sysroot, name)
            if member.isdir():
                if dest.is_symlink():
                    dest.unlink()
                dest.mkdir(parents=True, exist_ok=True)
                continue

            dest.parent.mkdir(parents=True, exist_ok=True)
            if member.issym():
                _unlink_if_exists(dest)
                target = member.linkname
                if target.startswith("/"):
                    abs_target = sysroot / target.lstrip("/")
                    target = os.path.relpath(abs_target, dest.parent)
                os.symlink(target, dest)
            elif member.islnk():
                target_path = _safe_dest(sysroot, member.linkname.lstrip("./"))
                deferred_hardlinks.append((target_path, dest))
            elif member.isfile():
                _unlink_if_exists(dest)
                src_f = tf.extractfile(member)
                if src_f is None:
                    continue
                with src_f, dest.open("wb") as out_f:
                    shutil.copyfileobj(src_f, out_f)
                mode = (member.mode & 0o777) | 0o600
                os.chmod(dest, mode)

    for target_path, dest in deferred_hardlinks:
        _unlink_if_exists(dest)
        dest.parent.mkdir(parents=True, exist_ok=True)
        os.link(target_path, dest)


def sysroot_lib_dirs(sysroot: Path) -> str:
    """Return colon-separated shared-library search directories inside sysroot."""
    candidates = [
        sysroot / "usr/lib/x86_64-linux-gnu",
        sysroot / "lib/x86_64-linux-gnu",
        sysroot / "usr/lib",
        sysroot / "lib",
    ]
    return ":".join(str(p) for p in candidates if p.is_dir())


def sysroot_ld_so(sysroot: Path) -> Path:
    """Return the bundled x86_64 dynamic loader inside sysroot."""
    ld_so = sysroot.resolve() / "lib/x86_64-linux-gnu/ld-linux-x86-64.so.2"
    if not ld_so.exists():
        raise FileNotFoundError(f"Expected bundled dynamic loader at {ld_so}")
    return ld_so


def _inspect_x86_64_elf(path: Path) -> tuple[bool, bool]:
    """Return (is_dynamic, has_interp) for an x86_64 ET_EXEC/ET_DYN ELF file."""
    try:
        with path.open("rb") as fh:
            ehdr = fh.read(64)
            if len(ehdr) < 64 or ehdr[:4] != _ELF_MAGIC or ehdr[4] != _ELFCLASS64 or ehdr[5] != _ELFDATA2LSB:
                return (False, False)
            e_type, e_machine = struct.unpack_from("<HH", ehdr, 16)
            if e_type not in (_ET_EXEC, _ET_DYN) or e_machine != _EM_X86_64:
                return (False, False)
            e_phoff = struct.unpack_from("<Q", ehdr, 32)[0]
            e_phentsize, e_phnum = struct.unpack_from("<HH", ehdr, 54)
            if e_phoff == 0 or e_phentsize < 4 or e_phnum == 0:
                return (False, False)
            fh.seek(e_phoff)
            phdrs = fh.read(e_phentsize * e_phnum)
    except OSError:
        return (False, False)

    is_dynamic = has_interp = False
    for idx in range(e_phnum):
        offset = idx * e_phentsize
        if offset + 4 > len(phdrs):
            break
        p_type = struct.unpack_from("<I", phdrs, offset)[0]
        is_dynamic = is_dynamic or p_type == _PT_DYNAMIC
        has_interp = has_interp or p_type == _PT_INTERP
    return (is_dynamic, has_interp)


def relocate_sysroot_elfs(sysroot: Path, patchelf: Path) -> list[Path]:
    """Rewrite DT_RPATH and PT_INTERP on every x86_64 dynamic ELF in scratch sysroot."""
    sysroot, patchelf = sysroot.resolve(), patchelf.resolve()
    ld_so = sysroot_ld_so(sysroot)
    ld_st = os.stat(ld_so)
    lib_dirs = sysroot_lib_dirs(sysroot)
    seen_inodes: set[tuple[int, int]] = {(ld_st.st_dev, ld_st.st_ino)}
    targets: list[tuple[Path, bool]] = []

    for dirpath, _dirnames, filenames in os.walk(sysroot, followlinks=False):
        for filename in filenames:
            path = Path(dirpath) / filename
            try:
                st = os.lstat(path)
            except OSError:
                continue
            if not stat.S_ISREG(st.st_mode):
                continue
            inode_key = (st.st_dev, st.st_ino)
            if inode_key in seen_inodes:
                continue
            seen_inodes.add(inode_key)
            is_dynamic, has_interp = _inspect_x86_64_elf(path)
            if is_dynamic:
                targets.append((path, has_interp))

    def _patch_one(item: tuple[Path, bool]) -> Path | None:
        path, has_interp = item
        # Keep --set-rpath and --set-interpreter as two separate patchelf
        # invocations (rpath first, interpreter second). Combining both flags in
        # a single invocation can corrupt PT_LOAD/PT_GNU_RELRO on large PIE
        # binaries such as GCC cc1; see https://github.com/NixOS/patchelf/issues/674.
        subprocess.run(
            [str(patchelf), "--set-rpath", lib_dirs, "--force-rpath", str(path)],
            check=True, capture_output=True, text=True,
        )
        if has_interp:
            subprocess.run(
                [str(patchelf), "--set-interpreter", str(ld_so), str(path)],
                check=True, capture_output=True, text=True,
            )
            return path
        return None

    with ThreadPoolExecutor(max_workers=min(8, os.cpu_count() or 1)) as pool:
        patched_execs = [p for p in pool.map(_patch_one, targets) if p is not None]
    patched_execs.sort()
    return patched_execs


def verify_relocated_elfs(patched_execs: list[Path], sysroot: Path) -> None:
    """Verify every relocated executable resolves all libraries inside sysroot."""
    sysroot_resolved = sysroot.resolve()
    sysroot_prefix = str(sysroot_resolved) + os.sep

    def _check_one(exe: Path) -> str | None:
        proc = subprocess.run(
            [str(exe)],
            env={"LD_TRACE_LOADED_OBJECTS": "1"},
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            detail = (proc.stderr or proc.stdout).strip()
            return f"{exe}: loader trace failed (rc={proc.returncode}): {detail}"
        for raw_line in proc.stdout.splitlines():
            line = raw_line.strip()
            if not line:
                continue
            if "not found" in line:
                return f"{exe}: unresolved shared library: {line}"
            if "=>" in line:
                rhs = line.split("=>", 1)[1].strip()
                resolved = rhs.split(" (", 1)[0].strip()
                if resolved.startswith("/") and not resolved.startswith(sysroot_prefix):
                    return f"{exe}: leaked host library outside sysroot: {line}"
            elif line.startswith("/"):
                resolved = line.split(" (", 1)[0].strip()
                if not resolved.startswith(sysroot_prefix):
                    return f"{exe}: leaked host loader outside sysroot: {line}"
        return None

    workers = min(8, os.cpu_count() or 1)
    failures: list[str] = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for err in pool.map(_check_one, patched_execs):
            if err is not None:
                failures.append(err)

    cc1 = sysroot_resolved / "usr/lib/gcc/x86_64-linux-gnu/11/cc1"
    if cc1.is_file():
        proc = subprocess.run(
            [str(cc1), "--version"],
            env={},
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            detail = (proc.stderr or proc.stdout).strip()
            failures.append(f"{cc1}: --version failed (rc={proc.returncode}): {detail}")

    if failures:
        summary = "\n".join(failures[:10])
        raise RuntimeError(
            f"Post-relocation ELF verification failed ({len(failures)} error(s)):\n{summary}"
        )


def rewrite_shebangs(root: Path, sysroot: Path) -> int:
    """Rewrite absolute host shebangs under root to point inside sysroot.

    Raises ValueError if any rewritten shebang line would exceed 127 bytes.
    """
    sysroot_resolved = sysroot.resolve()
    sysroot_prefix = str(sysroot_resolved) + os.sep
    rewritten = 0

    for dirpath, _dirnames, filenames in os.walk(root, followlinks=False):
        for filename in filenames:
            path = Path(dirpath) / filename
            try:
                st = os.lstat(path)
            except OSError:
                continue
            if not stat.S_ISREG(st.st_mode):
                continue
            with path.open("rb") as fh:
                if fh.read(2) != b"#!":
                    continue
                fh.seek(0)
                data = fh.read()

            newline_idx = data.find(b"\n")
            if newline_idx == -1:
                first_line_bytes = data
                remainder = b""
            else:
                first_line_bytes = data[:newline_idx]
                remainder = data[newline_idx:]

            try:
                first_line = first_line_bytes.decode("utf-8")
            except UnicodeDecodeError:
                continue

            body = first_line[2:].lstrip(" \t")
            if not body:
                continue
            parts = body.split(None, 1)
            interp = parts[0]
            if not interp.startswith("/") or interp.startswith(sysroot_prefix):
                continue

            mapped = sysroot_resolved / interp.lstrip("/")
            if not (mapped.exists() or mapped.is_symlink()):
                continue

            rest = f" {parts[1]}" if len(parts) > 1 else ""
            new_line = f"#!{mapped}{rest}"
            new_line_bytes = new_line.encode("utf-8")
            if len(new_line_bytes) > MAX_SHEBANG_BYTES:
                raise ValueError(
                    f"Rewritten shebang for {path} exceeds {MAX_SHEBANG_BYTES}-byte "
                    f"Linux limit ({len(new_line_bytes)} bytes): {new_line!r}"
                )

            path.write_bytes(new_line_bytes + remainder)
            rewritten += 1

    return rewritten
