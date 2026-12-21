"""Extract a rules_distroless apt flat tarball into a relocatable sysroot."""

from __future__ import annotations

import os
import shutil
import stat
import tarfile
from pathlib import Path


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
