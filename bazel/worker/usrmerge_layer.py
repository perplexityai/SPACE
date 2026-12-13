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

_USRMERGE_PREFIXES = ("bin", "sbin", "lib", "lib64")

# Documentation, man pages, locales, and packaging metadata that are never read
# at runtime by worker services (matching slim container hygiene while keeping
# every runtime binary, shared library, config file, and CA bundle intact).
_PRUNED_PREFIXES = (
    "./usr/share/doc/",
    "./usr/share/man/",
    "./usr/share/info/",
    "./usr/share/locale/",
    "./usr/share/lintian/",
    "./usr/share/bash-completion/",
    "./var/lib/apt/lists/",
)


def is_pruned_path(path: str) -> bool:
    """Return True if a normalized merged-usr tar path should be pruned."""
    normalized = path.rstrip("/") + "/"
    return any(normalized.startswith(prefix) for prefix in _PRUNED_PREFIXES)


def rewrite_path(path: str) -> str:
    """Rewrite leading bin/sbin/lib/lib64 paths into usr/."""
    normalized = path.lstrip("./")
    if not normalized:
        return "."
    parts = normalized.split("/", 1)
    if parts[0] in _USRMERGE_PREFIXES:
        rest = parts[1] if len(parts) > 1 else ""
        return f"./usr/{parts[0]}/{rest}".rstrip("/") if rest else f"./usr/{parts[0]}"
    return f"./{normalized}"


def normalize_tar(src_path: str, dst_path: str) -> None:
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
