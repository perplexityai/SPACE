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

from usrmerge_lib import (
    PRUNED_PREFIXES as _PRUNED_PREFIXES,
    USRMERGE_PREFIXES as _USRMERGE_PREFIXES,
    is_pruned_path,
    rewrite_usrmerge_path as rewrite_path,
)


def normalize_tar(src_path: str, dst_path: str) -> None:
    seen: set[str] = set()
    os.makedirs(os.path.dirname(dst_path) or ".", exist_ok=True)
    with (
        tarfile.open(src_path, "r:*") as src,
        tarfile.open(dst_path, "w", format=tarfile.GNU_FORMAT) as dst,
    ):
        for member in src.getmembers():
            new_name = rewrite_path(member.name)
            if new_name in (".", "./") or is_pruned_path(
                new_name, is_dir=member.isdir(), is_symlink=member.issym()
            ):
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


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="Input tar layer")
    parser.add_argument("--output", required=True, help="Output merged-usr tar layer")
    args = parser.parse_args()
    normalize_tar(args.input, args.output)


if __name__ == "__main__":
    main()
