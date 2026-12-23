"""Shared merged-usr path rewriting and pruning helpers for Ubuntu 24.04 layers.

Ubuntu 24.04 uses a merged-usr layout where /bin, /sbin, /lib, and /lib64 are
symlinks to /usr/{bin,sbin,lib,lib64}. Debian/Ubuntu .deb archives still carry
top-level ./bin/, ./sbin/, ./lib/, and ./lib64/ entries; normalizing those
prefixes under ./usr/ preserves the merged-usr symlinks for both OCI worker
layers and Firecracker seed ext4 rootfs images.
"""

from __future__ import annotations

USRMERGE_PREFIXES: tuple[str, ...] = ("bin", "sbin", "lib", "lib64")

# Documentation, man pages, locales, and packaging metadata that are never read
# at runtime (keeping every runtime binary, shared library, config file, and CA
# bundle intact).
PRUNED_PREFIXES: tuple[str, ...] = (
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
