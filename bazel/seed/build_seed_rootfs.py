"""Build a hermetic, unprivileged Firecracker seed rootfs (ext4 image or tar).

Split into two cacheable stages:
1. ``base`` (``//bazel/seed:base_rootfs``): assembles the Ubuntu 26.04 (resolute)
   minimal bootable ext4 image from Bazel-managed ``rules_distroless`` apt
   layers, CA certificates, and checked-in static guest configuration under
   ``bazel/seed/rootfs_files/``. Has zero dependency on ``spaced`` or
   ``spaced-svc`` so Rust edits reuse the cached base image.
2. ``overlay`` (``//bazel/seed:rootfs``): fast overlay that copies
   ``base_rootfs.ext4``, expands it with payload + runtime headroom, and
   injects ``spaced``, ``spaced-svc``, ``/etc/spaced/version``, and
   ``/etc/spaced/compatibility-family`` via hermetic ``debugfs -w``,
   ``tune2fs -T``, and ``e2fsck -fn``.

``base-tar`` (``:base_rootfs_tar``) and ``overlay-tar`` (``:rootfs_tar``) write
the same two trees as deterministic tarballs, with the same cache split.

All stages run completely unprivileged (no root, no loop mount, no fakeroot,
no network access) while preserving exact root/user ownership, setuid/setgid
bits, special permissions, and ``/dev/vsock``.
"""

from __future__ import annotations

import argparse
import os
import re
import shutil
import stat
import subprocess
import tarfile
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

try:
    from usrmerge_lib import (
        PRUNED_PREFIXES as _PRUNED_PREFIXES,
        USRMERGE_PREFIXES as _USRMERGE_PREFIXES,
        is_pruned_path,
        rewrite_usrmerge_path,
    )
except ImportError:  # pragma: no cover - allows standalone pytest invocation from repo root
    from bazel.usrmerge.usrmerge_lib import (
        PRUNED_PREFIXES as _PRUNED_PREFIXES,
        USRMERGE_PREFIXES as _USRMERGE_PREFIXES,
        is_pruned_path,
        rewrite_usrmerge_path,
    )

try:
    from python.runfiles import Runfiles
except ImportError:  # pragma: no cover - allows standalone invocation outside Bazel
    Runfiles = None

# Fixed UUID, directory hash seed, and fake timestamp for deterministic ext4 images.
_FIXED_EXT4_UUID = "57a0e5e1-5e3d-4000-8000-000000000001"
_FIXED_EXT4_HASH_SEED = "57a0e5e1-5e3d-4000-8000-000000000002"
_FIXED_EXT4_TIME = "1700000000"
_FIXED_EXT4_LAST_CHECK = datetime.fromtimestamp(
    int(_FIXED_EXT4_TIME), tz=timezone.utc
).strftime("%Y%m%d%H%M%S")
_INITIAL_IMG_BYTES = 1024 * 1024 * 1024  # 1024 MiB sparse staging image
_HEADROOM_BYTES = 100 * 1024 * 1024  # 100 MiB headroom (SSH host keys, logs, journal)

_BASE_REQUIRED_E2FSPROGS = frozenset({"mke2fs", "debugfs", "e2fsck", "resize2fs", "tune2fs"})
_OVERLAY_REQUIRED_E2FSPROGS = frozenset({"debugfs", "dumpe2fs", "e2fsck", "resize2fs", "tune2fs"})
_ALL_E2FSPROGS = _BASE_REQUIRED_E2FSPROGS | _OVERLAY_REQUIRED_E2FSPROGS

# Static /dev/vsock character device.
_VSOCK_MAJOR = 10
_VSOCK_MINOR = 241
_VSOCK_MODE = 0o666

# Static guest configuration files checked in under bazel/seed/rootfs_files/.
# Tuple fields: (guest_rel_path, mode, uid, gid).
# Explicit metadata is kept here because Git only tracks 0644/0755 bits.
_STATIC_ROOTFS_FILES: tuple[tuple[str, int, int, int], ...] = (
    ("etc/passwd", 0o644, 0, 0),
    ("etc/group", 0o644, 0, 0),
    ("etc/shadow", 0o640, 0, 42),
    ("etc/gshadow", 0o640, 0, 42),
    # Ubuntu creates /etc/environment outside any package, and the systemd
    # package's environment.d/99-environment.conf symlinks to it.
    ("etc/environment", 0o644, 0, 0),
    ("etc/nsswitch.conf", 0o644, 0, 0),
    ("etc/shells", 0o644, 0, 0),
    ("etc/machine-id", 0o444, 0, 0),
    ("etc/timezone", 0o644, 0, 0),
    ("etc/pam.d/common-auth", 0o644, 0, 0),
    ("etc/pam.d/common-account", 0o644, 0, 0),
    ("etc/pam.d/common-session", 0o644, 0, 0),
    ("etc/pam.d/common-session-noninteractive", 0o644, 0, 0),
    ("etc/pam.d/common-password", 0o644, 0, 0),
    ("etc/sudoers.d/user", 0o440, 0, 0),
    ("etc/ssh/sshd_config", 0o644, 0, 0),
    ("etc/fstab", 0o644, 0, 0),
    ("etc/hostname", 0o644, 0, 0),
    ("etc/hosts", 0o644, 0, 0),
    ("etc/resolv.conf", 0o644, 0, 0),
    ("etc/apt/sources.list.d/ubuntu.sources", 0o644, 0, 0),
    ("usr/local/sbin/space-configure-apt-mirror", 0o755, 0, 0),
    ("etc/systemd/network/10-eth.network", 0o644, 0, 0),
    ("etc/systemd/system/ssh.socket.d/00-space-fast-boot.conf", 0o644, 0, 0),
    ("etc/systemd/system/ssh.service.d/00-space-sessions.conf", 0o644, 0, 0),
    ("etc/systemd/system/space.slice", 0o644, 0, 0),
    ("etc/systemd/system/space-sessions.slice", 0o644, 0, 0),
    ("etc/tmpfiles.d/systemd-nologin.conf", 0o644, 0, 0),
    ("etc/tmpfiles.d/tmp.conf", 0o644, 0, 0),
    ("etc/systemd/system/space-user-sessions.service", 0o644, 0, 0),
    ("etc/systemd/system/space.target", 0o644, 0, 0),
    ("etc/systemd/system/space-workloads.service", 0o644, 0, 0),
    ("etc/systemd/system/spaced.service", 0o644, 0, 0),
    ("etc/systemd/journald.conf.d/00-volatile.conf", 0o644, 0, 0),
)

# Units masked to /dev/null (mirrors templates/firecracker/seed/rootfs-builder.sh).
MASKED_SYSTEMD_UNITS = (
    "console-setup.service",
    "keyboard-setup.service",
    "setvtrgb.service",
    "pollinate.service",
    "dbus.service",
    "dbus.socket",
    "systemd-journal-flush.service",
    "systemd-networkd-persistent-storage.service",
    "systemd-networkd.service",
    "systemd-networkd.socket",
    "systemd-networkd-varlink.socket",
    "systemd-networkd-resolve-hook.socket",
    "systemd-networkd-wait-online.service",
    "e2scrub_reap.service",
    "systemd-logind.service",
    "systemd-hostnamed.service",
    "systemd-hostnamed.socket",
    "systemd-binfmt.service",
    "modprobe@configfs.service",
    "modprobe@drm.service",
    "modprobe@efi_pstore.service",
    "ldconfig.service",
    "systemd-pstore.service",
    "systemd-network-generator.service",
    "systemd-udevd.service",
    "systemd-udev-trigger.service",
    "systemd-modules-load.service",
    "systemd-journal-catalog-update.service",
    "systemd-update-done.service",
    "systemd-remount-fs.service",
    "systemd-sysusers.service",
    "systemd-sysctl.service",
    "sys-kernel-debug.mount",
    "dev-hugepages.mount",
    "dev-mqueue.mount",
    "tmp.mount",
    "getty@tty1.service",
    "gpu-manager.service",
    "secureboot-db.service",
    "sshd-keygen.service",
    "sshd@sshd-keygen.service",
    "sshd-vsock.socket",
    "sshd-unix-local.socket",
    "lxd-installer.socket",
    "unattended-upgrades.service",
    "ua-reboot-cmds.service",
    "ubuntu-advantage.service",
    "update-notifier-download.service",
)

# Standard Debian update-alternatives symlinks normally created by package
# postinst scripts (rules_distroless unpacks .deb data without running postinst).
_DEBIAN_ALTERNATIVES: tuple[tuple[str, str, str], ...] = (
    ("awk", "usr/bin/awk", "/usr/bin/mawk"),
    ("nawk", "usr/bin/nawk", "/usr/bin/mawk"),
    ("which", "usr/bin/which", "/usr/bin/which.debianutils"),
    ("pager", "usr/bin/pager", "/usr/bin/more"),
    ("rmt", "usr/sbin/rmt", "/usr/sbin/rmt-tar"),
    # Ubuntu 26.04 registers sudo-rs (priority 50) above sudo.ws (40), so the
    # minimal cloud image behind templates/firecracker/recipes/seed.toml
    # resolves sudo to sudo-rs; match it.
    ("sudo", "usr/bin/sudo", "/usr/lib/cargo/bin/sudo"),
    ("sudoedit", "usr/bin/sudoedit", "/usr/lib/cargo/bin/sudo"),
    ("visudo", "usr/sbin/visudo", "/usr/lib/cargo/bin/visudo"),
)


@dataclass
class InodeMeta:
    uid: int
    gid: int
    mode: int  # Permission bits only (0o0000..0o7777)
    kind: str  # "file", "dir", "symlink"


def parse_workspace_version(cargo_toml_text: str) -> str:
    """Extract [workspace.package] version from Cargo.toml."""
    in_workspace_pkg = False
    for line in cargo_toml_text.splitlines():
        stripped = line.strip()
        if stripped == "[workspace.package]":
            in_workspace_pkg = True
            continue
        if stripped.startswith("["):
            in_workspace_pkg = False
            continue
        if in_workspace_pkg:
            m = re.match(r'^version\s*=\s*"([^"]+)"', stripped)
            if m:
                return m.group(1)
    raise ValueError("Could not find [workspace.package] version in Cargo.toml")


def spaced_compatibility_family(version: str) -> str:
    """Compute spaced compatibility family from SemVer string."""
    core = version.split("+", 1)[0].split("-", 1)[0]
    parts = core.split(".")
    if len(parts) != 3 or not all(p.isdigit() for p in parts):
        raise ValueError(f"Invalid SemVer version: {version}")
    major, minor, patch = parts
    if major == "0":
        if minor == "0":
            return f"0.0.{patch}"
        return f"0.{minor}"
    return major


def _normalize_rel(path: str) -> str:
    return path.lstrip("./").rstrip("/")


def _ensure_parent_dirs(
    staging: Path, rel: str, meta: dict[str, InodeMeta]
) -> None:
    parts = Path(rel).parts[:-1]
    cur = Path()
    for part in parts:
        cur = cur / part
        key = cur.as_posix()
        disk = staging / cur
        if not disk.exists() and not disk.is_symlink():
            disk.mkdir(mode=0o755, exist_ok=True)
            meta.setdefault(key, InodeMeta(uid=0, gid=0, mode=0o755, kind="dir"))


def extract_tar_usrmerge(
    tar_path: Path,
    staging: Path,
    meta: dict[str, InodeMeta],
    *,
    apply_usrmerge: bool = True,
    prune: bool = True,
) -> None:
    """Extract a tar archive into staging while recording exact inode metadata."""
    deferred_hardlinks: list[tuple[str, str, int, int, int]] = []
    with tarfile.open(tar_path, "r:*") as tf:
        for member in tf.getmembers():
            raw_name = member.name
            raw_rel = _normalize_rel(raw_name)
            # Skip top-level usrmerge symlinks (e.g. ./lib -> ./usr/lib from
            # base-files); rewriting them to ./usr/lib would create a
            # self-referential symlink. populate_base_overlay creates them cleanly.
            if apply_usrmerge and raw_rel in _USRMERGE_PREFIXES and member.issym():
                continue
            if apply_usrmerge:
                rewritten = rewrite_usrmerge_path(raw_name)
            else:
                rewritten = "./" + raw_name.lstrip("./")
            if rewritten in (".", "./"):
                continue
            if prune and is_pruned_path(rewritten):
                continue
            rel = _normalize_rel(rewritten)
            if not rel:
                continue

            dest = staging / rel
            _ensure_parent_dirs(staging, rel, meta)

            if member.isdir():
                if dest.is_symlink():
                    dest.unlink()
                dest.mkdir(mode=0o755, exist_ok=True)
                # Keep staging directory writable so subsequent layers can add files.
                os.chmod(dest, 0o755)
                meta[rel] = InodeMeta(
                    uid=member.uid,
                    gid=member.gid,
                    mode=member.mode & 0o7777,
                    kind="dir",
                )
            elif member.issym():
                if dest.exists() or dest.is_symlink():
                    if dest.is_dir() and not dest.is_symlink():
                        shutil.rmtree(dest)
                    else:
                        dest.unlink()
                os.symlink(member.linkname, dest)
                meta[rel] = InodeMeta(
                    uid=member.uid,
                    gid=member.gid,
                    mode=0o777,
                    kind="symlink",
                )
            elif member.islnk():
                target_rewritten = (
                    rewrite_usrmerge_path(member.linkname)
                    if apply_usrmerge
                    else "./" + member.linkname.lstrip("./")
                )
                target_rel = _normalize_rel(target_rewritten)
                deferred_hardlinks.append(
                    (rel, target_rel, member.uid, member.gid, member.mode & 0o7777)
                )
            elif member.isfile():
                if dest.exists() or dest.is_symlink():
                    if dest.is_dir() and not dest.is_symlink():
                        shutil.rmtree(dest)
                    else:
                        dest.unlink()
                src_f = tf.extractfile(member)
                assert src_f is not None
                with open(dest, "wb") as dst_f:
                    shutil.copyfileobj(src_f, dst_f)
                # Strip setuid/setgid on staging disk; debugfs restores exact bits.
                disk_mode = (member.mode & 0o0777) | 0o0600
                os.chmod(dest, disk_mode)
                meta[rel] = InodeMeta(
                    uid=member.uid,
                    gid=member.gid,
                    mode=member.mode & 0o7777,
                    kind="file",
                )

    for rel, target_rel, uid, gid, mode in deferred_hardlinks:
        dest = staging / rel
        target = staging / target_rel
        _ensure_parent_dirs(staging, rel, meta)
        if dest.exists() or dest.is_symlink():
            dest.unlink()
        if target.exists():
            os.link(target, dest)
            target_meta = meta.get(target_rel)
            if target_meta is not None:
                meta[rel] = InodeMeta(
                    uid=target_meta.uid,
                    gid=target_meta.gid,
                    mode=target_meta.mode,
                    kind="file",
                )
            else:
                meta[rel] = InodeMeta(uid=uid, gid=gid, mode=mode, kind="file")


def _write_file(
    staging: Path,
    meta: dict[str, InodeMeta],
    rel: str,
    content: str | bytes,
    *,
    mode: int = 0o644,
    uid: int = 0,
    gid: int = 0,
) -> None:
    rel = _normalize_rel(rel)
    _ensure_parent_dirs(staging, rel, meta)
    dest = staging / rel
    if dest.exists() or dest.is_symlink():
        if dest.is_dir() and not dest.is_symlink():
            shutil.rmtree(dest)
        else:
            dest.unlink()
    data = content.encode("utf-8") if isinstance(content, str) else content
    dest.write_bytes(data)
    os.chmod(dest, (mode & 0o0777) | 0o0600)
    meta[rel] = InodeMeta(uid=uid, gid=gid, mode=mode & 0o7777, kind="file")


def _mkdir(
    staging: Path,
    meta: dict[str, InodeMeta],
    rel: str,
    *,
    mode: int = 0o755,
    uid: int = 0,
    gid: int = 0,
) -> None:
    rel = _normalize_rel(rel)
    _ensure_parent_dirs(staging, rel, meta)
    dest = staging / rel
    if dest.is_symlink():
        dest.unlink()
    dest.mkdir(mode=0o755, exist_ok=True)
    os.chmod(dest, 0o755)
    meta[rel] = InodeMeta(uid=uid, gid=gid, mode=mode & 0o7777, kind="dir")


def _symlink(
    staging: Path,
    meta: dict[str, InodeMeta],
    rel: str,
    target: str,
    *,
    uid: int = 0,
    gid: int = 0,
) -> None:
    rel = _normalize_rel(rel)
    _ensure_parent_dirs(staging, rel, meta)
    dest = staging / rel
    if dest.exists() or dest.is_symlink():
        if dest.is_dir() and not dest.is_symlink():
            shutil.rmtree(dest)
        else:
            dest.unlink()
    os.symlink(target, dest)
    meta[rel] = InodeMeta(uid=uid, gid=gid, mode=0o777, kind="symlink")


def default_rootfs_files_dir() -> Path:
    """Locate the checked-in bazel/seed/rootfs_files directory."""
    sibling = Path(__file__).parent / "rootfs_files"
    if sibling.is_dir():
        return sibling
    marker = _resolve_runfile("_main/bazel/seed/rootfs_files/etc/passwd")
    return marker.parent.parent


_ARM64_UBUNTU_SOURCES = """\
Types: deb
URIs: http://ports.ubuntu.com/ubuntu-ports/
Suites: resolute resolute-updates resolute-backports resolute-security
Components: main universe restricted multiverse
Signed-By: /usr/share/keyrings/ubuntu-archive-keyring.gpg
"""


def populate_base_overlay(
    staging: Path,
    meta: dict[str, InodeMeta],
    *,
    rootfs_files_dir: Path | None = None,
    arch: str = "amd64",
) -> None:
    """Apply usrmerge symlinks, Debian postinst essentials, and static SPACE config."""
    files_dir = default_rootfs_files_dir() if rootfs_files_dir is None else rootfs_files_dir
    if not files_dir.is_dir():
        raise FileNotFoundError(f"rootfs_files directory not found: {files_dir}")

    # 1. Top-level merged-usr symlinks.
    for top in _USRMERGE_PREFIXES:
        _symlink(staging, meta, top, f"usr/{top}")

    # 2. Standard Linux & SPACE directories.
    for d in (
        "dev",
        "proc",
        "sys",
        "run",
        "run/sshd",
        "mnt",
        "opt",
        "srv",
        "media",
        "var/log",
        "var/log/apt",
        "var/cache",
        "var/cache/apt/archives/partial",
        "var/lib/apt/lists/partial",
        "var/lib/dpkg/info",
        "var/lib/dpkg/triggers",
        "var/lib/dpkg/updates",
        "var/lib/systemd",
        "usr/local/bin",
        "usr/local/sbin",
        "etc/alternatives",
        "etc/apt/apt.conf.d",
        "etc/apt/sources.list.d",
        "etc/spaced",
        "etc/ssh",
        "etc/ssh/sshd_config.d",
        "etc/tmpfiles.d",
        "etc/systemd/journald.conf.d",
        "etc/systemd/network",
        "etc/systemd/system",
        "etc/systemd/system/space.target.wants",
        "etc/systemd/system/sockets.target.wants",
        "etc/systemd/system/ssh.socket.d",
        "etc/systemd/system/ssh.service.d",
        "home",
    ):
        _mkdir(staging, meta, d, mode=0o755, uid=0, gid=0)

    _mkdir(staging, meta, "tmp", mode=0o1777, uid=0, gid=0)
    _mkdir(staging, meta, "var/tmp", mode=0o1777, uid=0, gid=0)
    _mkdir(staging, meta, "run/lock", mode=0o1777, uid=0, gid=0)
    _symlink(staging, meta, "var/run", "/run")
    _symlink(staging, meta, "var/lock", "/run/lock")

    _mkdir(staging, meta, "root", mode=0o700, uid=0, gid=0)
    _mkdir(staging, meta, "root/.ssh", mode=0o700, uid=0, gid=0)
    _mkdir(staging, meta, "home/user", mode=0o755, uid=2000, gid=2000)
    _mkdir(staging, meta, "home/user/.ssh", mode=0o700, uid=2000, gid=2000)
    _mkdir(staging, meta, "home/user/workspace", mode=0o755, uid=2000, gid=2000)
    _mkdir(staging, meta, "etc/sudoers.d", mode=0o750, uid=0, gid=0)

    # 2b. Debian update-alternatives symlinks (awk, which, pager, rmt).
    for alt_name, link_rel, target in _DEBIAN_ALTERNATIVES:
        target_disk = staging / target.lstrip("/")
        if target_disk.exists() or target_disk.is_symlink():
            _symlink(staging, meta, f"etc/alternatives/{alt_name}", target)
            _symlink(staging, meta, link_rel, f"/etc/alternatives/{alt_name}")

    # 3. Static guest configuration files from bazel/seed/rootfs_files/.
    for rel, mode, uid, gid in _STATIC_ROOTFS_FILES:
        if rel == "etc/apt/sources.list.d/ubuntu.sources" and arch == "arm64":
            _write_file(staging, meta, rel, _ARM64_UBUNTU_SOURCES, mode=mode, uid=uid, gid=gid)
            continue
        src = files_dir / rel
        if not src.is_file():
            raise FileNotFoundError(f"Missing static rootfs file: {src}")
        _write_file(staging, meta, rel, src.read_bytes(), mode=mode, uid=uid, gid=gid)

    _symlink(staging, meta, "etc/localtime", "/usr/share/zoneinfo/UTC")

    # 4. Sudo permissions (sudo package ships /etc/sudoers as 0644 before postinst).
    if "etc/sudoers" in meta:
        meta["etc/sudoers"] = InodeMeta(uid=0, gid=0, mode=0o440, kind="file")

    if not (staging / "var/lib/dpkg/status").exists():
        _write_file(staging, meta, "var/lib/dpkg/status", "", mode=0o644)

    # 5. Systemd enablement symlinks and masks.
    _symlink(staging, meta, "etc/systemd/system/default.target", "space.target")
    _symlink(
        staging,
        meta,
        "etc/systemd/system/space.target.wants/spaced.service",
        "/etc/systemd/system/spaced.service",
    )
    _symlink(
        staging,
        meta,
        "etc/systemd/system/sockets.target.wants/ssh.socket",
        "/usr/lib/systemd/system/ssh.socket",
    )

    for unit in MASKED_SYSTEMD_UNITS:
        _symlink(staging, meta, f"etc/systemd/system/{unit}", "/dev/null")

    # Remove persistent journal dir if present so journald stays volatile.
    journal_dir = staging / "var/log/journal"
    if journal_dir.exists() or journal_dir.is_symlink():
        shutil.rmtree(journal_dir)
        meta.pop("var/log/journal", None)


def _quote_debugfs_path(path: str) -> str:
    escaped = path.replace('"', '""')
    return f'"{escaped}"'


def _walk_staging(staging: Path, meta: dict[str, InodeMeta]) -> Iterator[tuple[str, InodeMeta]]:
    """Yield every staged path with its guest ownership, mode and on-disk kind."""
    # Walk the actual staging tree so every packed inode gets deterministic
    # root/package ownership (never the build host's UID/GID).
    all_paths: list[tuple[str, str]] = []
    for root, dirs, files in os.walk(staging, followlinks=False):
        dirs.sort()
        files.sort()
        rel_root = Path(root).relative_to(staging)
        if rel_root != Path("."):
            all_paths.append((rel_root.as_posix(), "dir"))
        for d in list(dirs):
            p = Path(root) / d
            if p.is_symlink():
                rel = (rel_root / d).as_posix()
                all_paths.append((rel, "symlink"))
                dirs.remove(d)
        for f in files:
            p = Path(root) / f
            rel = (rel_root / f).as_posix()
            kind = "symlink" if p.is_symlink() else "file"
            all_paths.append((rel, kind))

    for rel, actual_kind in all_paths:
        entry = meta.get(rel)
        if entry is None:
            mode = stat.S_IMODE(os.lstat(staging / rel).st_mode)
            yield rel, InodeMeta(uid=0, gid=0, mode=mode, kind=actual_kind)
        else:
            yield rel, InodeMeta(uid=entry.uid, gid=entry.gid, mode=entry.mode, kind=actual_kind)


def generate_debugfs_fixups(staging: Path, meta: dict[str, InodeMeta]) -> list[str]:
    """Generate debugfs -w commands to restore exact uid/gid/mode and /dev/vsock."""
    cmds: list[str] = []
    for rel, inode in _walk_staging(staging, meta):
        qpath = _quote_debugfs_path("/" + rel)
        cmds.append(f"sif {qpath} uid {inode.uid}")
        cmds.append(f"sif {qpath} gid {inode.gid}")
        if inode.kind == "file":
            full_mode = stat.S_IFREG | (inode.mode & 0o7777)
            cmds.append(f"sif {qpath} mode 0{full_mode:o}")
        elif inode.kind == "dir":
            full_mode = stat.S_IFDIR | (inode.mode & 0o7777)
            cmds.append(f"sif {qpath} mode 0{full_mode:o}")

    cmds.extend(
        [
            "cd /dev",
            f"mknod vsock c {_VSOCK_MAJOR} {_VSOCK_MINOR}",
            "cd /",
            "sif /dev/vsock uid 0",
            "sif /dev/vsock gid 0",
            f"sif /dev/vsock mode 0{stat.S_IFCHR | _VSOCK_MODE:o}",
        ]
    )
    return cmds


def _overlay_entries(
    *,
    spaced_bin: Path,
    spaced_svc_bin: Path,
    version_file: Path,
    compat_family_file: Path,
) -> tuple[tuple[Path, str, int], ...]:
    """Return (host path, guest path, mode) for each root-owned overlay file."""
    return (
        (spaced_bin, "/usr/local/bin/spaced", 0o755),
        (spaced_svc_bin, "/usr/local/bin/spaced-svc", 0o755),
        (version_file, "/etc/spaced/version", 0o644),
        (compat_family_file, "/etc/spaced/compatibility-family", 0o644),
    )


def generate_overlay_debugfs_commands(
    *,
    spaced_bin: Path,
    spaced_svc_bin: Path,
    version_file: Path,
    compat_family_file: Path,
) -> list[str]:
    """Generate debugfs -w commands to inject spaced binaries and version metadata."""
    cmds: list[str] = []
    for host_path, guest_path, mode in _overlay_entries(
        spaced_bin=spaced_bin,
        spaced_svc_bin=spaced_svc_bin,
        version_file=version_file,
        compat_family_file=compat_family_file,
    ):
        qhost = _quote_debugfs_path(str(host_path))
        qguest = _quote_debugfs_path(guest_path)
        full_mode = stat.S_IFREG | (mode & 0o7777)
        cmds.extend(
            [
                f"write {qhost} {qguest}",
                f"sif {qguest} uid 0",
                f"sif {qguest} gid 0",
                f"sif {qguest} mode 0{full_mode:o}",
            ]
        )
    return cmds


def compute_overlay_target_size(
    block_count: int,
    block_size: int,
    payload_bytes: int,
    headroom_bytes: int = _HEADROOM_BYTES,
) -> int:
    """Compute block-aligned target ext4 size for base + payload + runtime headroom."""
    extra_blocks = (payload_bytes + headroom_bytes + block_size - 1) // block_size
    return (block_count + extra_blocks) * block_size


def _run(cmd: list[str], *, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, env=env, check=True, text=True, capture_output=True)


def _resolve_runfile(raw_path: str) -> Path:
    """Resolve a direct filesystem path or Bazel rlocationpath."""
    direct = Path(raw_path)
    if direct.exists():
        return direct
    if Runfiles is None:
        raise FileNotFoundError(
            f"path '{raw_path}' does not exist and Bazel runfiles library is unavailable"
        )
    runfiles = Runfiles.Create()
    if runfiles is None:
        raise FileNotFoundError(
            f"failed to initialize Bazel runfiles while resolving '{raw_path}'"
        )
    resolved = runfiles.Rlocation(raw_path)
    if resolved:
        candidate = Path(resolved)
        if candidate.exists():
            return candidate
    raise FileNotFoundError(f"failed to resolve Bazel runfile '{raw_path}'")


def _find_e2fsprogs_bins(
    e2fsprogs_bins: list[str],
    *,
    required: frozenset[str] = _ALL_E2FSPROGS,
) -> dict[str, Path]:
    found: dict[str, Path] = {}
    for p_str in e2fsprogs_bins:
        p = _resolve_runfile(p_str)
        name = "mke2fs" if p.name == "mkfs.ext4" else p.name
        if name in _ALL_E2FSPROGS:
            found[name] = p
    missing = set(required) - set(found)
    if missing:
        raise RuntimeError(f"Missing e2fsprogs binaries: {sorted(missing)}")
    return found


def mke2fs_env(
    base_env: dict[str, str] | None = None,
    *,
    mke2fs_config: Path | None = None,
    e2fsck_config: Path | None = None,
) -> dict[str, str]:
    """Return environment variables enforcing deterministic e2fsprogs timestamps and config."""
    env = dict(os.environ if base_env is None else base_env)
    env["E2FSPROGS_FAKE_TIME"] = _FIXED_EXT4_TIME
    env["SOURCE_DATE_EPOCH"] = str(_FIXED_EXT4_TIME)
    env["TZ"] = "UTC"
    env["LC_ALL"] = "C"
    if mke2fs_config is not None:
        env["MKE2FS_CONFIG"] = str(mke2fs_config)
    if e2fsck_config is not None:
        env["E2FSCK_CONFIG"] = str(e2fsck_config)
    return env


def mke2fs_command(mke2fs_bin: Path, staging: Path, img_path: Path) -> list[str]:
    """Build the deterministic mke2fs command line for packing the ext4 rootfs."""
    return [
        str(mke2fs_bin),
        "-t",
        "ext4",
        "-O",
        "dir_nlink,large_dir",
        "-E",
        f"root_owner=0:0,hash_seed={_FIXED_EXT4_HASH_SEED}",
        "-U",
        _FIXED_EXT4_UUID,
        "-J",
        "size=4",
        "-m",
        "1",
        "-d",
        str(staging),
        "-F",
        str(img_path),
    ]


def _stage_base_tree(
    staging: Path,
    *,
    apt_tar: Path,
    cacerts_tar: Path,
    dpkg_database: Path,
    rootfs_files_dir: Path | None,
    arch: str,
) -> dict[str, InodeMeta]:
    """Assemble the base Ubuntu + static config tree and return its inode metadata."""
    staging.mkdir(mode=0o755)
    meta: dict[str, InodeMeta] = {}
    extract_tar_usrmerge(apt_tar, staging, meta, apply_usrmerge=True, prune=True)
    # Replaces the status file in apt_tar, which lists only requested packages.
    extract_tar_usrmerge(dpkg_database, staging, meta, apply_usrmerge=False, prune=False)
    extract_tar_usrmerge(cacerts_tar, staging, meta, apply_usrmerge=False, prune=False)
    populate_base_overlay(staging, meta, rootfs_files_dir=rootfs_files_dir, arch=arch)
    return meta


def build_base_ext4_image(
    *,
    apt_tar: Path,
    cacerts_tar: Path,
    dpkg_database: Path,
    e2fsprogs_bins: dict[str, Path],
    output_path: Path,
    rootfs_files_dir: Path | None = None,
    mke2fs_config: Path | None = None,
    e2fsck_config: Path | None = None,
    arch: str = "amd64",
) -> None:
    """Assemble base Ubuntu 26.04 + static config tree and pack a shrunk ext4 image."""
    env = mke2fs_env(mke2fs_config=mke2fs_config, e2fsck_config=e2fsck_config)

    with tempfile.TemporaryDirectory(prefix="space-seed-base-rootfs-") as tmp:
        tmp_dir = Path(tmp)
        staging = tmp_dir / "rootfs"
        meta = _stage_base_tree(
            staging,
            apt_tar=apt_tar,
            cacerts_tar=cacerts_tar,
            dpkg_database=dpkg_database,
            rootfs_files_dir=rootfs_files_dir,
            arch=arch,
        )

        fixups_path = tmp_dir / "fixups.cmd"
        fixups_path.write_text(
            "\n".join(generate_debugfs_fixups(staging, meta)) + "\n",
            encoding="utf-8",
        )

        img_path = tmp_dir / "base_rootfs.ext4"
        with open(img_path, "wb") as f:
            f.truncate(_INITIAL_IMG_BYTES)

        # Omit inline_data: libext2fs userspace population (mke2fs -d) with
        # inline_data creates inline symlinks that break e2fsck/resize2fs after
        # an xattr is added. Without inline_data, symlinks remain block-backed.
        _run(
            mke2fs_command(e2fsprogs_bins["mke2fs"], staging, img_path),
            env=env,
        )

        _run(
            [
                str(e2fsprogs_bins["debugfs"]),
                "-w",
                "-f",
                str(fixups_path),
                str(img_path),
            ],
            env=env,
        )

        # Verify and shrink to minimum size so the cached base image is compact.
        _run([str(e2fsprogs_bins["e2fsck"]), "-fn", str(img_path)], env=env)
        _run([str(e2fsprogs_bins["tune2fs"]), "-T", _FIXED_EXT4_LAST_CHECK, str(img_path)], env=env)
        _run([str(e2fsprogs_bins["resize2fs"]), "-M", str(img_path)], env=env)
        _run([str(e2fsprogs_bins["e2fsck"]), "-fn", str(img_path)], env=env)
        _run([str(e2fsprogs_bins["tune2fs"]), "-T", _FIXED_EXT4_LAST_CHECK, str(img_path)], env=env)

        output_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(img_path), str(output_path))


def _read_spaced_version(spaced_version_file: Path | None, cargo_toml: Path | None) -> str:
    if spaced_version_file is not None:
        spaced_version = spaced_version_file.read_text(encoding="utf-8").strip()
        if not spaced_version:
            raise ValueError(f"Empty spaced version file: {spaced_version_file}")
        return spaced_version
    if cargo_toml is not None:
        return parse_workspace_version(cargo_toml.read_text(encoding="utf-8"))
    raise ValueError("Either spaced_version_file or cargo_toml must be provided")


def overlay_ext4_image(
    *,
    base_rootfs: Path,
    spaced_bin: Path,
    spaced_svc_bin: Path,
    e2fsprogs_bins: dict[str, Path],
    output_path: Path,
    spaced_version_file: Path | None = None,
    cargo_toml: Path | None = None,
    e2fsck_config: Path | None = None,
) -> None:
    """Copy base_rootfs, expand with headroom, and inject spaced binaries + version."""
    spaced_version = _read_spaced_version(spaced_version_file, cargo_toml)
    spaced_compat = spaced_compatibility_family(spaced_version)

    env = mke2fs_env(e2fsck_config=e2fsck_config)

    with tempfile.TemporaryDirectory(prefix="space-seed-overlay-") as tmp:
        tmp_dir = Path(tmp)
        img_path = tmp_dir / "rootfs.ext4"
        shutil.copyfile(base_rootfs, img_path)
        os.chmod(img_path, 0o644)

        dump = _run([str(e2fsprogs_bins["dumpe2fs"]), "-h", str(img_path)], env=env).stdout
        block_count = None
        block_size = None
        for line in dump.splitlines():
            if line.startswith("Block count:"):
                block_count = int(line.split(":", 1)[1].strip())
            elif line.startswith("Block size:"):
                block_size = int(line.split(":", 1)[1].strip())
        if not block_count or not block_size:
            raise RuntimeError("Failed to parse Block count / Block size from dumpe2fs -h")

        payload_bytes = spaced_bin.stat().st_size + spaced_svc_bin.stat().st_size
        target_size = compute_overlay_target_size(block_count, block_size, payload_bytes)
        os.truncate(img_path, target_size)
        _run([str(e2fsprogs_bins["resize2fs"]), str(img_path)], env=env)

        version_file = tmp_dir / "version"
        version_file.write_text(f"{spaced_version}\n", encoding="utf-8")
        compat_file = tmp_dir / "compatibility-family"
        compat_file.write_text(f"{spaced_compat}\n", encoding="utf-8")

        overlay_cmd_path = tmp_dir / "overlay.cmd"
        overlay_cmd_path.write_text(
            "\n".join(
                generate_overlay_debugfs_commands(
                    spaced_bin=spaced_bin,
                    spaced_svc_bin=spaced_svc_bin,
                    version_file=version_file,
                    compat_family_file=compat_file,
                )
            )
            + "\n",
            encoding="utf-8",
        )

        _run(
            [
                str(e2fsprogs_bins["debugfs"]),
                "-w",
                "-f",
                str(overlay_cmd_path),
                str(img_path),
            ],
            env=env,
        )
        _run([str(e2fsprogs_bins["tune2fs"]), "-T", _FIXED_EXT4_LAST_CHECK, str(img_path)], env=env)
        _run([str(e2fsprogs_bins["e2fsck"]), "-fn", str(img_path)], env=env)

        output_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(img_path), str(output_path))


def _tar_info(rel: str, *, mode: int, uid: int = 0, gid: int = 0) -> tarfile.TarInfo:
    """Return a TarInfo for a guest path with the fixed timestamp and no host identity."""
    info = tarfile.TarInfo(f"./{rel}" if rel else ".")
    info.mode = mode
    info.uid = uid
    info.gid = gid
    info.mtime = int(_FIXED_EXT4_TIME)
    return info


def build_base_tar(
    *,
    apt_tar: Path,
    cacerts_tar: Path,
    dpkg_database: Path,
    output_path: Path,
    rootfs_files_dir: Path | None = None,
    arch: str = "amd64",
) -> None:
    """Pack the tree of build_base_ext4_image as a deterministic, path-sorted tar."""
    with tempfile.TemporaryDirectory(prefix="space-seed-base-rootfs-") as tmp:
        staging = Path(tmp) / "rootfs"
        meta = _stage_base_tree(
            staging,
            apt_tar=apt_tar,
            cacerts_tar=cacerts_tar,
            dpkg_database=dpkg_database,
            rootfs_files_dir=rootfs_files_dir,
            arch=arch,
        )

        members = [_tar_info("", mode=0o755)]
        members[0].type = tarfile.DIRTYPE
        vsock = _tar_info("dev/vsock", mode=_VSOCK_MODE)
        vsock.type = tarfile.CHRTYPE
        vsock.devmajor = _VSOCK_MAJOR
        vsock.devminor = _VSOCK_MINOR
        members.append(vsock)

        for rel, inode in _walk_staging(staging, meta):
            info = _tar_info(rel, mode=inode.mode, uid=inode.uid, gid=inode.gid)
            if inode.kind == "dir":
                info.type = tarfile.DIRTYPE
            elif inode.kind == "symlink":
                info.type = tarfile.SYMTYPE
                info.linkname = os.readlink(staging / rel)
            members.append(info)
        members.sort(key=lambda info: info.name)

        first_link: dict[int, str] = {}
        with tarfile.open(output_path, "w", format=tarfile.PAX_FORMAT) as tf:
            for info in members:
                if not info.isreg():
                    tf.addfile(info)
                    continue
                src = staging / info.name
                st = src.stat()
                target = first_link.setdefault(st.st_ino, info.name)
                if target != info.name:
                    info.type = tarfile.LNKTYPE
                    info.linkname = target
                    tf.addfile(info)
                    continue
                info.size = st.st_size
                with open(src, "rb") as f:
                    tf.addfile(info, f)


def overlay_tar(
    *,
    base_tar: Path,
    spaced_bin: Path,
    spaced_svc_bin: Path,
    output_path: Path,
    spaced_version_file: Path | None = None,
    cargo_toml: Path | None = None,
) -> None:
    """Copy base_tar and add the files that overlay_ext4_image injects."""
    spaced_version = _read_spaced_version(spaced_version_file, cargo_toml)
    spaced_compat = spaced_compatibility_family(spaced_version)

    with tempfile.TemporaryDirectory(prefix="space-seed-overlay-") as tmp:
        version_file = Path(tmp) / "version"
        version_file.write_text(f"{spaced_version}\n", encoding="utf-8")
        compat_file = Path(tmp) / "compatibility-family"
        compat_file.write_text(f"{spaced_compat}\n", encoding="utf-8")
        overlay = {
            f".{guest_path}": (host_path, mode)
            for host_path, guest_path, mode in _overlay_entries(
                spaced_bin=spaced_bin,
                spaced_svc_bin=spaced_svc_bin,
                version_file=version_file,
                compat_family_file=compat_file,
            )
        }

        with (
            tarfile.open(base_tar, "r:") as base,
            tarfile.open(output_path, "w", format=tarfile.PAX_FORMAT) as out,
        ):
            for member in base:
                if member.name in overlay:
                    continue
                if member.islnk() and member.linkname in overlay:
                    raise ValueError(f"{member.name} is a hard link to replaced {member.linkname}")
                out.addfile(member, base.extractfile(member) if member.isreg() else None)
            for name, (host_path, mode) in sorted(overlay.items()):
                info = _tar_info(name.removeprefix("./"), mode=mode)
                info.size = host_path.stat().st_size
                with open(host_path, "rb") as f:
                    out.addfile(info, f)


def _add_base_inputs(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--arch", choices=("amd64", "arm64"), default="amd64")
    parser.add_argument("--apt-tar", required=True, type=Path)
    parser.add_argument("--cacerts-tar", required=True, type=Path)
    parser.add_argument("--dpkg-database", required=True, type=Path)
    parser.add_argument("--rootfs-files-dir", type=Path, default=None)
    # A file inside rootfs_files/ locates the directory under both _main and
    # external/<repo>/ execroots, which a fixed relative directory cannot.
    parser.add_argument("--rootfs-files-marker", type=Path, default=None)
    parser.add_argument("--output", required=True, type=Path)


def _add_overlay_inputs(parser: argparse.ArgumentParser) -> None:
    version_group = parser.add_mutually_exclusive_group(required=True)
    version_group.add_argument("--spaced-version-file", type=Path, default=None)
    version_group.add_argument("--cargo-toml", type=Path, default=None)
    parser.add_argument("--spaced", required=True, type=Path)
    parser.add_argument("--spaced-svc", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    base_parser = subparsers.add_parser("base", help="Build the cached base Ubuntu 26.04 ext4 image")
    _add_base_inputs(base_parser)
    base_parser.add_argument("--mke2fs-config", type=Path, default=None)
    base_parser.add_argument("--e2fsck-config", type=Path, default=None)
    base_parser.add_argument("--e2fsprogs-bin", action="append", required=True)

    overlay_parser = subparsers.add_parser(
        "overlay", help="Inject spaced binaries and version metadata onto base_rootfs"
    )
    overlay_parser.add_argument("--base-rootfs", required=True, type=Path)
    _add_overlay_inputs(overlay_parser)
    overlay_parser.add_argument("--e2fsck-config", type=Path, default=None)
    overlay_parser.add_argument("--e2fsprogs-bin", action="append", required=True)

    base_tar_parser = subparsers.add_parser(
        "base-tar", help="Build the cached base Ubuntu 26.04 tree as a tar"
    )
    _add_base_inputs(base_tar_parser)

    overlay_tar_parser = subparsers.add_parser(
        "overlay-tar", help="Add spaced binaries and version metadata to the base tar"
    )
    overlay_tar_parser.add_argument("--base-tar", required=True, type=Path)
    _add_overlay_inputs(overlay_tar_parser)

    args = parser.parse_args()

    if args.command in ("base", "base-tar") and args.rootfs_files_marker is not None:
        if args.rootfs_files_dir is not None:
            parser.error("--rootfs-files-dir and --rootfs-files-marker are mutually exclusive")
        args.rootfs_files_dir = args.rootfs_files_marker.parent.parent

    if args.command == "base":
        e2fsprogs_bins = _find_e2fsprogs_bins(
            args.e2fsprogs_bin, required=_BASE_REQUIRED_E2FSPROGS
        )
        build_base_ext4_image(
            apt_tar=args.apt_tar,
            cacerts_tar=args.cacerts_tar,
            dpkg_database=args.dpkg_database,
            rootfs_files_dir=args.rootfs_files_dir,
            e2fsprogs_bins=e2fsprogs_bins,
            output_path=args.output,
            mke2fs_config=args.mke2fs_config,
            e2fsck_config=args.e2fsck_config,
            arch=args.arch,
        )
    elif args.command == "overlay":
        e2fsprogs_bins = _find_e2fsprogs_bins(
            args.e2fsprogs_bin, required=_OVERLAY_REQUIRED_E2FSPROGS
        )
        overlay_ext4_image(
            base_rootfs=args.base_rootfs,
            spaced_version_file=args.spaced_version_file,
            cargo_toml=args.cargo_toml,
            spaced_bin=args.spaced,
            spaced_svc_bin=args.spaced_svc,
            e2fsprogs_bins=e2fsprogs_bins,
            output_path=args.output,
            e2fsck_config=args.e2fsck_config,
        )
    elif args.command == "base-tar":
        build_base_tar(
            apt_tar=args.apt_tar,
            cacerts_tar=args.cacerts_tar,
            dpkg_database=args.dpkg_database,
            rootfs_files_dir=args.rootfs_files_dir,
            output_path=args.output,
            arch=args.arch,
        )
    elif args.command == "overlay-tar":
        overlay_tar(
            base_tar=args.base_tar,
            spaced_version_file=args.spaced_version_file,
            cargo_toml=args.cargo_toml,
            spaced_bin=args.spaced,
            spaced_svc_bin=args.spaced_svc,
            output_path=args.output,
        )


if __name__ == "__main__":
    main()
