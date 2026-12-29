"""Shared merged-usr path rewriting and pruning helpers for Ubuntu 24.04 layers.

Ubuntu 24.04 uses a merged-usr layout where /bin, /sbin, /lib, and /lib64 are
symlinks to /usr/{bin,sbin,lib,lib64}. Debian/Ubuntu .deb archives still carry
top-level ./bin/, ./sbin/, ./lib/, and ./lib64/ entries; normalizing those
prefixes under ./usr/ preserves the merged-usr symlinks for both OCI worker
layers and Firecracker seed ext4 rootfs images.
"""

from __future__ import annotations

import posixpath

USRMERGE_PREFIXES: tuple[str, ...] = ("bin", "sbin", "lib", "lib64")

# Documentation, man pages, locales, and packaging metadata that are never read
# at runtime (keeping every runtime binary, shared library, config file, and CA
# bundle intact). is_pruned_path exempts the license notices under _DOC_ROOT.
PRUNED_PREFIXES: tuple[str, ...] = (
    "./usr/share/doc/",
    "./usr/share/man/",
    "./usr/share/info/",
    "./usr/share/locale/",
    "./usr/share/lintian/",
    "./usr/share/bash-completion/",
    "./var/lib/apt/lists/",
)


_DOC_ROOT = "./usr/share/doc/"


def _is_license_notice(path: str, *, is_dir: bool, is_symlink: bool) -> bool:
    """Return True for the /usr/share/doc entries that carry a package's license.

    Debian Policy 12.5 puts the license at /usr/share/doc/<package>/copyright, and
    lets a package replace its doc directory with a symlink to another package's.
    Apache-2.0 section 4(d) also requires passing on an upstream NOTICE file.
    """
    match path.removeprefix(_DOC_ROOT).rstrip("/").split("/"):
        case [""]:
            return is_dir
        case [_]:
            return is_dir or is_symlink
        case [_, name]:
            return name == "copyright" or name.upper().startswith("NOTICE")
        case _:
            return False


def is_pruned_path(path: str, *, is_dir: bool = False, is_symlink: bool = False) -> bool:
    """Return True if a merged-usr tar path should be pruned."""
    normalized = "./" + posixpath.normpath("/" + path).lstrip("/") + "/"
    if normalized.startswith(_DOC_ROOT):
        return not _is_license_notice(normalized, is_dir=is_dir, is_symlink=is_symlink)
    return any(normalized.startswith(prefix) for prefix in PRUNED_PREFIXES)


def rewrite_usrmerge_path(path: str) -> str:
    """Rewrite leading bin/sbin/lib/lib64 paths into usr/."""
    normalized = path.lstrip("./")
    if not normalized:
        return "."
    parts = normalized.split("/", 1)
    if parts[0] in USRMERGE_PREFIXES:
        rest = parts[1] if len(parts) > 1 else ""
        return f"./usr/{parts[0]}/{rest}".rstrip("/") if rest else f"./usr/{parts[0]}"
    return f"./{normalized}"


rewrite_path = rewrite_usrmerge_path
