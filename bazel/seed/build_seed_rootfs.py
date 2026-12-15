"""Build a hermetic, unprivileged Firecracker seed ext4 rootfs image.

Assembles an Ubuntu 24.04 (noble) minimal bootable rootfs from Bazel-managed
rules_distroless apt layers, CA certificates, guest binaries (spaced,
spaced-svc), and synthesized Debian postinst / SPACE systemd configuration.

Uses hermetic e2fsprogs (mke2fs -d + debugfs -w + e2fsck + resize2fs) so the
action runs completely unprivileged (no root, no loop mount, no fakeroot, no
network access) while preserving exact root/user ownership, setuid/setgid bits,
special permissions, and /dev/vsock.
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
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

try:
    from python.runfiles import Runfiles
except ImportError:  # pragma: no cover - allows standalone invocation outside Bazel
    Runfiles = None

_USRMERGE_PREFIXES = ("bin", "sbin", "lib", "lib64")

_PRUNED_PREFIXES = (
    "./usr/share/doc/",
    "./usr/share/man/",
    "./usr/share/info/",
    "./usr/share/locale/",
    "./usr/share/lintian/",
    "./usr/share/bash-completion/",
    "./var/lib/apt/lists/",
)

# Fixed UUID, directory hash seed, and fake timestamp for deterministic ext4 images.
_FIXED_EXT4_UUID = "57a0e5e1-5e3d-4000-8000-000000000001"
_FIXED_EXT4_HASH_SEED = "57a0e5e1-5e3d-4000-8000-000000000002"
_FIXED_EXT4_TIME = "1700000000"
_FIXED_EXT4_LAST_CHECK = datetime.fromtimestamp(
    int(_FIXED_EXT4_TIME), tz=timezone.utc
).strftime("%Y%m%d%H%M%S")
_INITIAL_IMG_BYTES = 1024 * 1024 * 1024  # 1024 MiB sparse staging image
_HEADROOM_BYTES = 100 * 1024 * 1024  # 100 MiB headroom (SSH host keys, logs, journal)

# ---------------------------------------------------------------------------
# Synthesized Debian postinst & SPACE guest configuration files
# ---------------------------------------------------------------------------

_ETC_PASSWD = """\
root:x:0:0:root:/root:/bin/bash
daemon:x:1:1:daemon:/usr/sbin:/usr/sbin/nologin
bin:x:2:2:bin:/bin:/usr/sbin/nologin
sys:x:3:3:sys:/dev:/usr/sbin/nologin
sync:x:4:65534:sync:/bin:/bin/sync
games:x:5:60:games:/usr/games:/usr/sbin/nologin
man:x:6:12:man:/var/cache/man:/usr/sbin/nologin
lp:x:7:7:lp:/var/spool/lpd:/usr/sbin/nologin
mail:x:8:8:mail:/var/mail:/usr/sbin/nologin
news:x:9:9:news:/var/spool/news:/usr/sbin/nologin
uucp:x:10:10:uucp:/var/spool/uucp:/usr/sbin/nologin
proxy:x:13:13:proxy:/bin:/usr/sbin/nologin
www-data:x:33:33:www-data:/var/www:/usr/sbin/nologin
backup:x:34:34:backup:/var/backups:/usr/sbin/nologin
list:x:38:38:Mailing List Manager:/var/list:/usr/sbin/nologin
irc:x:39:39:ircd:/run/ircd:/usr/sbin/nologin
_apt:x:42:65534::/nonexistent:/usr/sbin/nologin
sshd:x:100:65534::/run/sshd:/usr/sbin/nologin
messagebus:x:101:101::/nonexistent:/usr/sbin/nologin
systemd-network:x:998:998:systemd Network Management:/:/usr/sbin/nologin
systemd-resolve:x:997:997:systemd Resolver:/:/usr/sbin/nologin
nobody:x:65534:65534:nobody:/nonexistent:/usr/sbin/nologin
user:x:2000:2000:SPACE Sandbox User:/home/user:/bin/bash
"""

_ETC_GROUP = """\
root:x:0:
daemon:x:1:
bin:x:2:
sys:x:3:
adm:x:4:
tty:x:5:
disk:x:6:
lp:x:7:
mail:x:8:
news:x:9:
uucp:x:10:
man:x:12:
proxy:x:13:
kmem:x:15:
dialout:x:20:
fax:x:21:
voice:x:22:
cdrom:x:24:
floppy:x:25:
tape:x:26:
sudo:x:27:user
audio:x:29:
dip:x:30:
www-data:x:33:
backup:x:34:
operator:x:37:
list:x:38:
irc:x:39:
src:x:40:
shadow:x:42:
utmp:x:43:
video:x:44:
sasl:x:45:
plugdev:x:46:
staff:x:50:
games:x:60:
users:x:100:
messagebus:x:101:
systemd-journal:x:999:
systemd-network:x:998:
systemd-resolve:x:997:
nogroup:x:65534:
user:x:2000:
"""

_ETC_SHADOW = """\
root:*:19800:0:99999:7:::
daemon:*:19800:0:99999:7:::
bin:*:19800:0:99999:7:::
sys:*:19800:0:99999:7:::
sync:*:19800:0:99999:7:::
games:*:19800:0:99999:7:::
man:*:19800:0:99999:7:::
lp:*:19800:0:99999:7:::
mail:*:19800:0:99999:7:::
news:*:19800:0:99999:7:::
uucp:*:19800:0:99999:7:::
proxy:*:19800:0:99999:7:::
www-data:*:19800:0:99999:7:::
backup:*:19800:0:99999:7:::
list:*:19800:0:99999:7:::
irc:*:19800:0:99999:7:::
_apt:*:19800:0:99999:7:::
sshd:*:19800:0:99999:7:::
messagebus:*:19800:0:99999:7:::
systemd-network:*:19800:0:99999:7:::
systemd-resolve:*:19800:0:99999:7:::
nobody:*:19800:0:99999:7:::
user:!:19800:0:99999:7:::
"""

_ETC_GSHADOW = """\
root:*::
daemon:*::
bin:*::
sys:*::
adm:*::
tty:*::
disk:*::
lp:*::
mail:*::
news:*::
uucp:*::
man:*::
proxy:*::
kmem:*::
dialout:*::
fax:*::
voice:*::
cdrom:*::
floppy:*::
tape:*::
sudo:*::user
audio:*::
dip:*::
www-data:*::
backup:*::
operator:*::
list:*::
irc:*::
src:*::
shadow:*::
utmp:*::
video:*::
sasl:*::
plugdev:*::
staff:*::
games:*::
users:*::
messagebus:*::
systemd-journal:!::
systemd-network:!::
systemd-resolve:!::
nogroup:*::
user:!::
"""

_ETC_NSSWITCH = """\
passwd:         files
group:          files
shadow:         files
gshadow:        files

hosts:          files dns
networks:       files

protocols:      db files
services:       db files
ethers:         db files
rpc:            db files
"""

_ETC_SHELLS = """\
/bin/sh
/usr/bin/sh
/bin/dash
/usr/bin/dash
/bin/bash
/usr/bin/bash
"""

_PAM_COMMON_AUTH = """\
auth\t[success=1 default=ignore]\tpam_unix.so nullok
auth\trequisite\t\t\tpam_deny.so
auth\trequired\t\t\tpam_permit.so
"""

_PAM_COMMON_ACCOUNT = """\
account\t[success=1 new_authtok_reqd=done default=ignore]\tpam_unix.so
account\trequisite\t\t\tpam_deny.so
account\trequired\t\t\tpam_permit.so
"""

_PAM_COMMON_SESSION = """\
session\t[default=1]\t\t\tpam_permit.so
session\trequisite\t\t\tpam_deny.so
session\trequired\t\t\tpam_permit.so
session\toptional\t\t\tpam_umask.so
session\trequired\t\t\tpam_unix.so
"""

_PAM_COMMON_SESSION_NONINTERACTIVE = """\
session\t[default=1]\t\t\tpam_permit.so
session\trequisite\t\t\tpam_deny.so
session\trequired\t\t\tpam_permit.so
session\toptional\t\t\tpam_umask.so
session\trequired\t\t\tpam_unix.so
"""

_PAM_COMMON_PASSWORD = """\
password\t[success=1 default=ignore]\tpam_unix.so obscure yescrypt
password\trequisite\t\t\tpam_deny.so
password\trequired\t\t\tpam_permit.so
"""

_SSHD_CONFIG = """\
Include /etc/ssh/sshd_config.d/*.conf
PermitRootLogin prohibit-password
PubkeyAuthentication yes
PasswordAuthentication no
KbdInteractiveAuthentication no
UsePAM yes
X11Forwarding no
PrintMotd no
AcceptEnv *
Subsystem\tsftp\t/usr/lib/openssh/sftp-server
"""

_UBUNTU_SOURCES = """\
Types: deb
URIs: http://archive.ubuntu.com/ubuntu/
Suites: noble noble-updates noble-backports
Components: main universe restricted multiverse
Signed-By: /usr/share/keyrings/ubuntu-archive-keyring.gpg

Types: deb
URIs: http://security.ubuntu.com/ubuntu/
Suites: noble-security
Components: main universe restricted multiverse
Signed-By: /usr/share/keyrings/ubuntu-archive-keyring.gpg
"""

_SPACE_CONFIGURE_APT_MIRROR = """\
#!/usr/bin/env bash
set -euo pipefail

mirror="${SPACE_UBUNTU_APT_MIRROR:-https://archive.ubuntu.com/ubuntu}"
mkdir -p /etc/apt/apt.conf.d
cat > /etc/apt/apt.conf.d/99space-apt-mirror <<'APTCONF'
Acquire::GzipIndexes "true";
APTCONF

mapfile -t files < <(find /etc/apt -type f \\( -name '*.sources' -o -name 'sources.list' \\) 2>/dev/null || true)
if ((${#files[@]} == 0)); then
  exit 0
fi

sed -i -E "s#https?://(archive|security)\\.ubuntu\\.com/ubuntu/?#${mirror}#g" "${files[@]}"
"""

_ETH_NETWORK = """\
[Match]
Name=eth0

[Network]
Address=169.254.0.21/30
DNS=8.8.8.8 1.1.1.1

[Route]
Gateway=169.254.0.22
PreferredSource=169.254.0.21
"""

_SSH_SOCKET_DROPIN = """\
[Unit]
DefaultDependencies=no
"""

_SSH_SERVICE_DROPIN = """\
[Service]
# Generate host keys lazily on first socket-activated SSH start so the
# hermetic RBE-cached seed image does not embed static private keys.
ExecStartPre=
ExecStartPre=/usr/bin/ssh-keygen -A
ExecStartPre=/usr/sbin/sshd -t
Slice=space-sessions.slice
# space.slice's limit, set by spaced from the task partition, is what binds,
# not systemd's per-unit default.
TasksMax=infinity
# A session killed for running out of memory must not stop or restart sshd
# for every other session.
OOMPolicy=continue
"""

_SPACE_SLICE = """\
[Unit]
Description=SPACE sandbox user work (API workloads, SSH sessions, template start command)
DefaultDependencies=no
Before=slices.target shutdown.target
Conflicts=shutdown.target

[Slice]
CPUWeight=1
IOWeight=1
MemoryMax=90%
TasksMax=90%
"""

_SPACE_SESSIONS_SLICE = """\
[Unit]
Description=SPACE sandbox sessions (SSH, template start command)
DefaultDependencies=no
Before=slices.target shutdown.target
Conflicts=shutdown.target

[Slice]
TasksMax=80%
"""

_TMPFILES_NOLOGIN = """\
# SPACE boots to space.target instead of multi-user.target. The vendor tmpfiles
# rule creates /run/nologin for the normal boot path and expects
# systemd-user-sessions.service to remove it later; space.target intentionally
# skips that service, so do not create /run/nologin in sandbox guests.
"""

_SPACE_USER_SESSIONS_SERVICE = """\
[Unit]
Description=Permit SPACE Sandbox User Sessions
DefaultDependencies=no
After=local-fs.target
Before=space.target ssh.socket ssh.service shutdown.target
Conflicts=shutdown.target

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/bin/rm -f /run/nologin /etc/nologin
"""

_SPACE_TARGET = """\
[Unit]
Description=SPACE Sandbox Target
DefaultDependencies=no
Requires=local-fs.target spaced.service space-user-sessions.service
Wants=ssh.socket
After=local-fs.target spaced.service space-user-sessions.service
Conflicts=shutdown.target
Before=shutdown.target
AllowIsolate=yes

[Install]
Alias=default.target
"""

_SPACE_WORKLOADS_SERVICE = """\
[Unit]
Description=SPACE API workloads (started by spaced)
DefaultDependencies=no
PartOf=spaced.service
StartLimitIntervalSec=0
Before=shutdown.target
Conflicts=shutdown.target

[Service]
Slice=space.slice
ExecStart=/usr/bin/sleep infinity
Delegate=yes
DelegateSubgroup=holder
Restart=always
RestartSec=1
OOMPolicy=continue
TasksMax=infinity
TimeoutStopSec=10
"""

_SPACED_SERVICE = """\
[Unit]
Description=SPACE Guest Daemon
DefaultDependencies=no
After=local-fs.target
Before=space.target basic.target shutdown.target
Conflicts=shutdown.target
Requires=space-workloads.service
After=space-workloads.service
StartLimitIntervalSec=0

[Service]
Type=notify
NotifyAccess=main
TimeoutStartSec=30
OOMScoreAdjust=-900
OOMPolicy=continue
Delegate=yes
TasksMax=infinity
LimitNOFILE=4096
WatchdogSec=0
ExecStartPre=-/bin/mknod -m 666 /dev/vsock c 10 241
ExecStartPre=/bin/sh -c 'test -d /sys/kernel/mm/transparent_hugepage || exit 0; echo madvise > /sys/kernel/mm/transparent_hugepage/enabled && echo never > /sys/kernel/mm/transparent_hugepage/defrag && echo 0 > /sys/kernel/mm/transparent_hugepage/khugepaged/defrag'
ExecStart=/usr/local/bin/spaced-svc
Restart=always
RestartSec=2
TimeoutStopSec=30
StandardOutput=journal+console
StandardError=journal+console

[Install]
WantedBy=space.target
"""

_JOURNALD_VOLATILE = """\
[Journal]
Storage=volatile
RuntimeMaxUse=16M
RuntimeMaxFileSize=2M
"""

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
)


@dataclass
class InodeMeta:
    uid: int
    gid: int
    mode: int  # Permission bits only (0o0000..0o7777)
    kind: str  # "file", "dir", "symlink"


def is_pruned_path(path: str) -> bool:
    """Return True if a normalized merged-usr tar path should be pruned."""
    normalized = path.rstrip("/") + "/"
    return any(normalized.startswith(prefix) for prefix in _PRUNED_PREFIXES)


def rewrite_usrmerge_path(path: str) -> str:
    """Rewrite leading bin/sbin/lib/lib64 paths into usr/."""
    normalized = path.lstrip("./")
    if not normalized:
        return "."
    parts = normalized.split("/", 1)
    if parts[0] in _USRMERGE_PREFIXES:
        rest = parts[1] if len(parts) > 1 else ""
        return f"./usr/{parts[0]}/{rest}".rstrip("/") if rest else f"./usr/{parts[0]}"
    return f"./{normalized}"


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
    rel = path.lstrip("./").rstrip("/")
    return rel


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
            # self-referential symlink. populate_overlay creates them cleanly.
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


def _copy_binary(
    staging: Path,
    meta: dict[str, InodeMeta],
    src: Path,
    rel: str,
    *,
    mode: int = 0o755,
) -> None:
    rel = _normalize_rel(rel)
    _ensure_parent_dirs(staging, rel, meta)
    dest = staging / rel
    if dest.exists() or dest.is_symlink():
        dest.unlink()
    shutil.copyfile(src, dest)
    os.chmod(dest, (mode & 0o0777) | 0o0600)
    meta[rel] = InodeMeta(uid=0, gid=0, mode=mode & 0o7777, kind="file")


def populate_overlay(
    staging: Path,
    meta: dict[str, InodeMeta],
    *,
    spaced_bin: Path,
    spaced_svc_bin: Path,
    spaced_version: str,
    spaced_compat_family: str,
) -> None:
    """Apply usrmerge symlinks, Debian postinst essentials, and SPACE guest config."""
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

    # 3. Account databases & NSS / PAM / shells / timezone.
    _write_file(staging, meta, "etc/passwd", _ETC_PASSWD, mode=0o644)
    _write_file(staging, meta, "etc/group", _ETC_GROUP, mode=0o644)
    _write_file(staging, meta, "etc/shadow", _ETC_SHADOW, mode=0o640, uid=0, gid=42)
    _write_file(staging, meta, "etc/gshadow", _ETC_GSHADOW, mode=0o640, uid=0, gid=42)
    _write_file(staging, meta, "etc/nsswitch.conf", _ETC_NSSWITCH, mode=0o644)
    _write_file(staging, meta, "etc/shells", _ETC_SHELLS, mode=0o644)
    _write_file(staging, meta, "etc/machine-id", "", mode=0o444)
    _write_file(staging, meta, "etc/timezone", "UTC\n", mode=0o644)
    _symlink(staging, meta, "etc/localtime", "/usr/share/zoneinfo/UTC")

    # PAM common-* (normally generated by pam-auth-update in libpam-runtime postinst).
    _write_file(staging, meta, "etc/pam.d/common-auth", _PAM_COMMON_AUTH, mode=0o644)
    _write_file(staging, meta, "etc/pam.d/common-account", _PAM_COMMON_ACCOUNT, mode=0o644)
    _write_file(staging, meta, "etc/pam.d/common-session", _PAM_COMMON_SESSION, mode=0o644)
    _write_file(
        staging,
        meta,
        "etc/pam.d/common-session-noninteractive",
        _PAM_COMMON_SESSION_NONINTERACTIVE,
        mode=0o644,
    )
    _write_file(staging, meta, "etc/pam.d/common-password", _PAM_COMMON_PASSWORD, mode=0o644)

    # 4. Sudo permissions (sudo package ships /etc/sudoers as 0644 before postinst).
    if "etc/sudoers" in meta:
        meta["etc/sudoers"] = InodeMeta(uid=0, gid=0, mode=0o440, kind="file")
    _write_file(
        staging,
        meta,
        "etc/sudoers.d/user",
        "user ALL=(ALL) NOPASSWD:ALL\n",
        mode=0o440,
    )

    # 5. OpenSSH server configuration.
    _write_file(staging, meta, "etc/ssh/sshd_config", _SSHD_CONFIG, mode=0o644)

    # 6. Networking, filesystem, and identity files.
    _write_file(staging, meta, "etc/fstab", "/dev/vda / ext4 defaults,noatime 0 1\n", mode=0o644)
    _write_file(staging, meta, "etc/hostname", "space-sandbox\n", mode=0o644)
    _write_file(
        staging,
        meta,
        "etc/hosts",
        "127.0.0.1 localhost\n127.0.0.1 space-sandbox\n::1 localhost ip6-localhost ip6-loopback\n",
        mode=0o644,
    )
    _write_file(
        staging,
        meta,
        "etc/resolv.conf",
        "nameserver 8.8.8.8\nnameserver 1.1.1.1\n",
        mode=0o644,
    )
    _write_file(
        staging,
        meta,
        "etc/apt/sources.list.d/ubuntu.sources",
        _UBUNTU_SOURCES,
        mode=0o644,
    )
    if not (staging / "var/lib/dpkg/status").exists():
        _write_file(staging, meta, "var/lib/dpkg/status", "", mode=0o644)
    _write_file(
        staging,
        meta,
        "usr/local/sbin/space-configure-apt-mirror",
        _SPACE_CONFIGURE_APT_MIRROR,
        mode=0o755,
    )

    # 7. Guest binaries (spaced + spaced-svc) and version metadata.
    _copy_binary(staging, meta, spaced_bin, "usr/local/bin/spaced", mode=0o755)
    _copy_binary(staging, meta, spaced_svc_bin, "usr/local/bin/spaced-svc", mode=0o755)
    _write_file(staging, meta, "etc/spaced/version", f"{spaced_version}\n", mode=0o644)
    _write_file(
        staging,
        meta,
        "etc/spaced/compatibility-family",
        f"{spaced_compat_family}\n",
        mode=0o644,
    )

    # 8. Systemd units, drop-ins, enablement symlinks, journald, and masks.
    _write_file(staging, meta, "etc/systemd/network/10-eth.network", _ETH_NETWORK, mode=0o644)
    _write_file(
        staging,
        meta,
        "etc/systemd/system/ssh.socket.d/00-space-fast-boot.conf",
        _SSH_SOCKET_DROPIN,
        mode=0o644,
    )
    _write_file(
        staging,
        meta,
        "etc/systemd/system/ssh.service.d/00-space-sessions.conf",
        _SSH_SERVICE_DROPIN,
        mode=0o644,
    )
    _write_file(staging, meta, "etc/systemd/system/space.slice", _SPACE_SLICE, mode=0o644)
    _write_file(
        staging,
        meta,
        "etc/systemd/system/space-sessions.slice",
        _SPACE_SESSIONS_SLICE,
        mode=0o644,
    )
    _write_file(staging, meta, "etc/tmpfiles.d/systemd-nologin.conf", _TMPFILES_NOLOGIN, mode=0o644)
    _write_file(
        staging,
        meta,
        "etc/systemd/system/space-user-sessions.service",
        _SPACE_USER_SESSIONS_SERVICE,
        mode=0o644,
    )
    _write_file(staging, meta, "etc/systemd/system/space.target", _SPACE_TARGET, mode=0o644)
    _write_file(
        staging,
        meta,
        "etc/systemd/system/space-workloads.service",
        _SPACE_WORKLOADS_SERVICE,
        mode=0o644,
    )
    _write_file(staging, meta, "etc/systemd/system/spaced.service", _SPACED_SERVICE, mode=0o644)
    _write_file(
        staging,
        meta,
        "etc/systemd/journald.conf.d/00-volatile.conf",
        _JOURNALD_VOLATILE,
        mode=0o644,
    )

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


def generate_debugfs_fixups(staging: Path, meta: dict[str, InodeMeta]) -> list[str]:
    """Generate debugfs -w commands to restore exact uid/gid/mode and /dev/vsock."""
    cmds: list[str] = []
    # Walk the actual staging tree so every inode written by mke2fs -d gets
    # deterministic root/package ownership (never the build host's UID/GID).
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
            uid, gid = 0, 0
            st_mode = os.lstat(staging / rel).st_mode
            mode = stat.S_IMODE(st_mode)
        else:
            uid, gid, mode = entry.uid, entry.gid, entry.mode

        qpath = _quote_debugfs_path("/" + rel)
        cmds.append(f"sif {qpath} uid {uid}")
        cmds.append(f"sif {qpath} gid {gid}")
        if actual_kind == "file":
            full_mode = stat.S_IFREG | (mode & 0o7777)
            cmds.append(f"sif {qpath} mode 0{full_mode:o}")
        elif actual_kind == "dir":
            full_mode = stat.S_IFDIR | (mode & 0o7777)
            cmds.append(f"sif {qpath} mode 0{full_mode:o}")

    # Static /dev/vsock character device (major 10, minor 241, mode 0666).
    cmds.extend(
        [
            "cd /dev",
            "mknod vsock c 10 241",
            "cd /",
            "sif /dev/vsock uid 0",
            "sif /dev/vsock gid 0",
            "sif /dev/vsock mode 020666",
        ]
    )
    return cmds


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


def _find_e2fsprogs_bins(e2fsprogs_bins: list[str]) -> dict[str, Path]:
    found: dict[str, Path] = {}
    for p_str in e2fsprogs_bins:
        p = _resolve_runfile(p_str)
        name = "mke2fs" if p.name == "mkfs.ext4" else p.name
        if name in ("mke2fs", "debugfs", "e2fsck", "resize2fs", "dumpe2fs", "tune2fs"):
            found[name] = p
    missing = {"mke2fs", "debugfs", "e2fsck", "resize2fs", "dumpe2fs", "tune2fs"} - set(found)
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


def build_ext4_image(
    *,
    apt_tar: Path,
    cacerts_tar: Path,
    spaced_bin: Path,
    spaced_svc_bin: Path,
    e2fsprogs_bins: dict[str, Path],
    output_path: Path,
    spaced_version_file: Path | None = None,
    cargo_toml: Path | None = None,
    mke2fs_config: Path | None = None,
    e2fsck_config: Path | None = None,
) -> None:
    """Assemble staging tree and pack a verified, shrunk ext4 rootfs image."""
    if spaced_version_file is not None:
        spaced_version = spaced_version_file.read_text(encoding="utf-8").strip()
        if not spaced_version:
            raise ValueError(f"Empty spaced version file: {spaced_version_file}")
    elif cargo_toml is not None:
        spaced_version = parse_workspace_version(cargo_toml.read_text(encoding="utf-8"))
    else:
        raise ValueError("Either spaced_version_file or cargo_toml must be provided")
    spaced_compat = spaced_compatibility_family(spaced_version)

    env = mke2fs_env(mke2fs_config=mke2fs_config, e2fsck_config=e2fsck_config)

    with tempfile.TemporaryDirectory(prefix="space-seed-rootfs-") as tmp:
        tmp_dir = Path(tmp)
        staging = tmp_dir / "rootfs"
        staging.mkdir(mode=0o755)
        meta: dict[str, InodeMeta] = {}

        extract_tar_usrmerge(apt_tar, staging, meta, apply_usrmerge=True, prune=True)
        extract_tar_usrmerge(cacerts_tar, staging, meta, apply_usrmerge=False, prune=False)
        populate_overlay(
            staging,
            meta,
            spaced_bin=spaced_bin,
            spaced_svc_bin=spaced_svc_bin,
            spaced_version=spaced_version,
            spaced_compat_family=spaced_compat,
        )

        fixups_path = tmp_dir / "fixups.cmd"
        fixups_path.write_text(
            "\n".join(generate_debugfs_fixups(staging, meta)) + "\n",
            encoding="utf-8",
        )

        img_path = tmp_dir / "rootfs.ext4"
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

        # Verify, shrink to minimum, then expand by 100 MiB headroom.
        _run([str(e2fsprogs_bins["e2fsck"]), "-fn", str(img_path)], env=env)
        _run([str(e2fsprogs_bins["tune2fs"]), "-T", _FIXED_EXT4_LAST_CHECK, str(img_path)], env=env)
        _run([str(e2fsprogs_bins["resize2fs"]), "-M", str(img_path)], env=env)
        _run([str(e2fsprogs_bins["e2fsck"]), "-fn", str(img_path)], env=env)
        _run([str(e2fsprogs_bins["tune2fs"]), "-T", _FIXED_EXT4_LAST_CHECK, str(img_path)], env=env)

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

        target_size = block_count * block_size + _HEADROOM_BYTES
        os.truncate(img_path, target_size)
        _run([str(e2fsprogs_bins["resize2fs"]), str(img_path)], env=env)
        _run([str(e2fsprogs_bins["e2fsck"]), "-fn", str(img_path)], env=env)

        output_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(img_path), str(output_path))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apt-tar", required=True, type=Path)
    parser.add_argument("--cacerts-tar", required=True, type=Path)
    version_group = parser.add_mutually_exclusive_group(required=True)
    version_group.add_argument("--spaced-version-file", type=Path, default=None)
    version_group.add_argument("--cargo-toml", type=Path, default=None)
    parser.add_argument("--spaced", required=True, type=Path)
    parser.add_argument("--spaced-svc", required=True, type=Path)
    parser.add_argument("--mke2fs-config", type=Path, default=None)
    parser.add_argument("--e2fsck-config", type=Path, default=None)
    parser.add_argument("--e2fsprogs-bin", action="append", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()

    e2fsprogs_bins = _find_e2fsprogs_bins(args.e2fsprogs_bin)
    build_ext4_image(
        apt_tar=args.apt_tar,
        cacerts_tar=args.cacerts_tar,
        spaced_version_file=args.spaced_version_file,
        cargo_toml=args.cargo_toml,
        spaced_bin=args.spaced,
        spaced_svc_bin=args.spaced_svc,
        e2fsprogs_bins=e2fsprogs_bins,
        output_path=args.output,
        mke2fs_config=args.mke2fs_config,
        e2fsck_config=args.e2fsck_config,
    )


if __name__ == "__main__":
    main()
