"""Normalize Debian/Ubuntu .deb tar layers for Ubuntu 24.04 merged-usr bases.

Ubuntu 24.04 base images ship /bin, /sbin, /lib, and /lib64 as symlinks to
/usr/{bin,sbin,lib,lib64}. Extracting a layer that contains top-level ./bin/,
./sbin/, ./lib/, or ./lib64/ directory entries replaces those symlinks in
overlayfs/containerd. This helper rewrites those prefixes under ./usr/ so the
merged-usr symlinks stay intact.
"""

from __future__ import annotations

import argparse
import os
import tarfile

from usrmerge_lib import is_pruned_path
from usrmerge_lib import rewrite_usrmerge_path as rewrite_path


def normalize_tar(
    src_path: str,
    dst_path: str,
    *,
    modes: dict[str, int] | None = None,
    groups: dict[str, int] | None = None,
) -> None:
    modes = dict(modes or {})
    groups = dict(groups or {})
    seen: set[str] = set()
    os.makedirs(os.path.dirname(dst_path) or ".", exist_ok=True)
    with (
        tarfile.open(src_path, "r:*") as src,
        tarfile.open(dst_path, "w", format=tarfile.GNU_FORMAT) as dst,
    ):
        for member in src.getmembers():
            new_name = rewrite_path(member.name)
            if new_name in (".", "./") or is_pruned_path(new_name):
                continue
            if member.isdir() and new_name in seen:
                continue
            info = tarfile.TarInfo(name=new_name)
            info.type = member.type
            info.mode = member.mode
            info.uid = member.uid
            info.gid = member.gid
            info.uname = member.uname
            info.gname = member.gname
            info.mtime = member.mtime
            info.size = member.size
            if member.isfile() and new_name in modes:
                info.mode = modes.pop(new_name)
            if member.isfile() and new_name in groups:
                info.gid = groups.pop(new_name)
                info.gname = ""
            if member.islnk():
                info.linkname = rewrite_path(member.linkname)
            elif member.issym():
                info.linkname = member.linkname
            if member.isfile():
                extracted = src.extractfile(member)
                dst.addfile(info, extracted)
            else:
                dst.addfile(info)
            seen.add(new_name)
        if modes or groups:
            raise ValueError(
                f"Overrides did not match regular files: {sorted(modes.keys() | groups.keys())}"
            )
        for prefix in ("bin", "lib", "sbin"):
            name = f"./{prefix}.usr-is-merged"
            if name not in seen:
                marker = tarfile.TarInfo(name)
                marker.type = tarfile.DIRTYPE
                marker.mode = 0o755
                dst.addfile(marker)


def _overrides(values: list[str], base: int) -> dict[str, int]:
    overrides = {}
    for value in values:
        path, number = value.rsplit("=", 1)
        key = rewrite_path(path)
        if key in overrides:
            raise ValueError(f"Duplicate override for {key}")
        overrides[key] = int(number, base)
    return overrides


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="Input tar layer")
    parser.add_argument("--output", required=True, help="Output merged-usr tar layer")
    parser.add_argument("--chmod", action="append", default=[], metavar="PATH=OCTAL")
    parser.add_argument("--chgrp", action="append", default=[], metavar="PATH=GID")
    args = parser.parse_args(argv)
    normalize_tar(
        args.input,
        args.output,
        modes=_overrides(args.chmod, 8),
        groups=_overrides(args.chgrp, 10),
    )


if __name__ == "__main__":
    main()
