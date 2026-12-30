"""Integration checks for the Bazel-built Firecracker seed rootfs.ext4 image.

Runs hermetic e2fsck and debugfs against //bazel/seed:rootfs to verify
filesystem integrity, ownership, setuid bits, special permissions, systemd
units, guest binaries, CA bundle, and /dev/vsock.
"""

from __future__ import annotations

import hashlib
import os
from pathlib import Path
import posixpath
import re
import stat
import subprocess
import tarfile
import tempfile
import unittest

try:
    from python.runfiles import Runfiles
except ImportError:  # pragma: no cover - allows standalone invocation outside Bazel
    Runfiles = None


def _resolve_runfile(raw_path: str) -> str:
    """Resolve a direct filesystem path or Bazel rlocationpath."""
    direct = Path(raw_path)
    if direct.exists():
        return str(direct)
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
    if resolved and Path(resolved).exists():
        return resolved
    raise FileNotFoundError(f"failed to resolve Bazel runfile '{raw_path}'")


def _tool_env(e2fsck_config: str | None = None) -> dict[str, str]:
    env = dict(os.environ)
    env["TZ"] = "UTC"
    env["LC_ALL"] = "C"
    if e2fsck_config is not None:
        env["E2FSCK_CONFIG"] = e2fsck_config
    return env


def _stat_inode(debugfs_bin: str, rootfs: str, path: str) -> dict[str, str]:
    proc = subprocess.run(
        [debugfs_bin, "-R", f"stat {path}", rootfs],
        env=_tool_env(),
        check=True,
        text=True,
        capture_output=True,
    )
    out = proc.stdout
    if "File not found" in proc.stderr or "Inode:" not in out:
        raise AssertionError(f"debugfs stat failed for {path}:\nstdout={out}\nstderr={proc.stderr}")

    info: dict[str, str] = {"raw": out}
    m = re.search(r"Mode:\s+([0-7]+)", out)
    if m:
        info["mode"] = m.group(1)
    m = re.search(r"User:\s+(\d+)\s+Group:\s+(\d+)", out)
    if m:
        info["uid"] = m.group(1)
        info["gid"] = m.group(2)
    m = re.search(r"Size:\s+(\d+)", out)
    if m:
        info["size"] = m.group(1)
    m = re.search(r"Type:\s+(\S+)", out)
    if m:
        info["type"] = m.group(1)
    m = re.search(r"Device major/minor number:\s+(\d+:\d+)", out)
    if m:
        info["dev"] = m.group(1)
    m = re.search(r'Fast link dest:\s+"([^"]*)"', out)
    if m:
        info["link_target"] = m.group(1)
    return info


def _readlink(debugfs_bin: str, rootfs: str, path: str, st: dict[str, str]) -> str:
    if "link_target" in st:
        return st["link_target"]
    proc = subprocess.run(
        [debugfs_bin, "-R", f"cat {path}", rootfs],
        env=_tool_env(),
        check=True,
        text=True,
        capture_output=True,
    )
    target = proc.stdout.rstrip("\n")
    if not target:
        raise AssertionError(f"empty symlink target for {path}:\nstat={st.get('raw', '')}")
    return target


def _resolve_symlink_chain(
    debugfs_bin: str, rootfs: str, path: str, max_hops: int = 16
) -> tuple[str, dict[str, str]]:
    cur = path
    for _ in range(max_hops):
        st = _stat_inode(debugfs_bin, rootfs, cur)
        if st.get("type") != "symlink":
            return cur, st
        target = _readlink(debugfs_bin, rootfs, cur, st)
        if target.startswith("/"):
            cur = posixpath.normpath(target)
        else:
            cur = posixpath.normpath(posixpath.join(posixpath.dirname(cur), target))
    raise AssertionError(f"symlink chain exceeded {max_hops} hops starting at {path} (at {cur})")


def _debian_order(char: str) -> int:
    if char.isdigit():
        return 0
    if char.isalpha():
        return ord(char)
    if char == "~":
        return -1
    return ord(char) + 256


def _verrevcmp(left: str, right: str) -> int:
    # A port of dpkg's lib/dpkg/version.c verrevcmp().
    i = j = 0
    while i < len(left) or j < len(right):
        while (i < len(left) and not left[i].isdigit()) or (
            j < len(right) and not right[j].isdigit()
        ):
            left_order = _debian_order(left[i]) if i < len(left) else 0
            right_order = _debian_order(right[j]) if j < len(right) else 0
            if left_order != right_order:
                return left_order - right_order
            i += 1
            j += 1
        while i < len(left) and left[i] == "0":
            i += 1
        while j < len(right) and right[j] == "0":
            j += 1
        first_diff = 0
        while i < len(left) and left[i].isdigit() and j < len(right) and right[j].isdigit():
            first_diff = first_diff or ord(left[i]) - ord(right[j])
            i += 1
            j += 1
        if i < len(left) and left[i].isdigit():
            return 1
        if j < len(right) and right[j].isdigit():
            return -1
        if first_diff:
            return first_diff
    return 0


def _compare_versions(left: str, right: str) -> int:
    """Order two Debian versions as dpkg does; the result's sign is what matters."""

    def split(version: str) -> tuple[int, str, str]:
        epoch, _, rest = version.partition(":") if ":" in version else ("0", "", version)
        upstream, _, revision = rest.rpartition("-") if "-" in rest else (rest, "", "")
        return int(epoch), upstream, revision

    left_epoch, left_upstream, left_revision = split(left)
    right_epoch, right_upstream, right_revision = split(right)
    if left_epoch != right_epoch:
        return left_epoch - right_epoch
    return _verrevcmp(left_upstream, right_upstream) or _verrevcmp(left_revision, right_revision)


_RELATIONS = {
    "<<": lambda c: c < 0,
    "<=": lambda c: c <= 0,
    "=": lambda c: c == 0,
    ">=": lambda c: c >= 0,
    ">>": lambda c: c > 0,
}
_RELATION = re.compile(
    r"^([a-z0-9][a-z0-9+.-]*)(?::[a-z0-9-]+)?\s*(?:\((<<|<=|=|>=|>>)\s*(\S+)\))?$"
)


def _unmet_dependencies(records: dict[str, dict[str, str]]) -> list[str]:
    """Depends/Pre-Depends of installed packages that no installed package satisfies."""
    provided: dict[str, list[str | None]] = {}
    for name, fields in records.items():
        provided.setdefault(name, []).append(fields["Version"])
        for entry in filter(None, (e.strip() for e in fields.get("Provides", "").split(","))):
            match = _RELATION.match(entry)
            if match is None:
                raise AssertionError(f"{name}: unparsable Provides entry {entry!r}")
            provided.setdefault(match.group(1), []).append(match.group(3))

    def satisfied(alternative: str) -> bool:
        match = _RELATION.match(alternative.strip())
        if match is None:
            raise AssertionError(f"unparsable dependency {alternative!r}")
        name, relation, version = match.groups()
        for candidate in provided.get(name, []):
            if relation is None:
                return True
            if candidate is not None and _RELATIONS[relation](
                _compare_versions(candidate, version)
            ):
                return True
        return False

    unmet = []
    for name, fields in sorted(records.items()):
        for field in ("Pre-Depends", "Depends"):
            for clause in filter(None, (c.strip() for c in fields.get(field, "").split(","))):
                if not any(satisfied(alternative) for alternative in clause.split("|")):
                    unmet.append(f"{name} {field}: {clause}")
    return unmet


class DebianVersionTest(unittest.TestCase):
    def test_compare_versions(self) -> None:
        for older, newer in (
            ("1.0", "1.1"),
            ("1.0~rc1", "1.0"),
            ("1.0", "1.0a"),
            ("1.0-1", "1.0-1ubuntu1"),
            ("2.9", "2.10"),
            ("1:2.0", "2:1.0"),
            ("1.0", "1.0+b1"),
            ("2.43-2ubuntu2", "2.43-2ubuntu2.3"),
        ):
            with self.subTest(older=older, newer=newer):
                self.assertLess(_compare_versions(older, newer), 0)
                self.assertGreater(_compare_versions(newer, older), 0)
        self.assertEqual(_compare_versions("1.0", "0:1.0-0"), 0)

    def test_unmet_dependencies(self) -> None:
        records = {
            "app": {"Version": "1", "Depends": "libc6 (>= 2.40), mail-transport-agent | exim4"},
            "libc6": {"Version": "2.43-2"},
            "postfix": {"Version": "3", "Provides": "mail-transport-agent"},
            "tool": {"Version": "1", "Pre-Depends": "libc6 (>> 2.43-2)", "Depends": "missing"},
        }
        self.assertEqual(
            _unmet_dependencies(records),
            ["tool Pre-Depends: libc6 (>> 2.43-2)", "tool Depends: missing"],
        )


class VerifySeedRootfsTest(unittest.TestCase):
    def setUp(self) -> None:
        if "TEST_SRCDIR" not in os.environ and not os.environ.get("SEED_ROOTFS"):
            self.skipTest(
                "requires Bazel-built seed rootfs "
                "(run via bazel test //bazel/seed:verify_seed_rootfs_test)"
            )
        self.rootfs = _resolve_runfile(os.environ["SEED_ROOTFS"])
        self.debugfs = _resolve_runfile(os.environ["DEBUGFS_BIN"])
        self.e2fsck = _resolve_runfile(os.environ["E2FSCK_BIN"])
        e2fsck_config_raw = os.environ.get("E2FSCK_CONFIG_FILE")
        self.e2fsck_config = _resolve_runfile(e2fsck_config_raw) if e2fsck_config_raw else None

    def test_e2fsck_clean(self) -> None:
        proc = subprocess.run(
            [self.e2fsck, "-fn", self.rootfs],
            env=_tool_env(self.e2fsck_config),
            text=True,
            capture_output=True,
        )
        self.assertEqual(
            proc.returncode,
            0,
            f"e2fsck -fn failed (rc={proc.returncode}):\n{proc.stdout}\n{proc.stderr}",
        )

    def test_rootfs_tar_matches_ext4(self) -> None:
        type_bits = {
            tarfile.REGTYPE: stat.S_IFREG,
            tarfile.DIRTYPE: stat.S_IFDIR,
            tarfile.SYMTYPE: stat.S_IFLNK,
            tarfile.CHRTYPE: stat.S_IFCHR,
        }
        tar_tree: dict[str, tuple[int, int, int, int]] = {}
        tar_links: dict[str, set[str]] = {}
        tar_symlinks: dict[str, str] = {}
        tar_hashes: dict[str, str] = {}
        dirs: list[str] = []
        with tarfile.open(_resolve_runfile(os.environ["SEED_ROOTFS_TAR"]), "r:") as tf:
            for member in tf:
                path = posixpath.normpath("/" + member.name)
                self.assertNotIn(path, tar_tree)
                if member.islnk():
                    target = posixpath.normpath("/" + member.linkname)
                    tar_tree[path] = tar_tree[target]
                    tar_links.setdefault(target, {target}).add(path)
                    if target in tar_hashes:
                        tar_hashes[path] = tar_hashes[target]
                    continue
                size = len(member.linkname.encode()) if member.issym() else member.size
                mode = type_bits[member.type] | member.mode
                tar_tree[path] = (mode, member.uid, member.gid, size)
                if member.issym():
                    tar_symlinks[path] = member.linkname
                elif member.isreg():
                    extracted = tf.extractfile(member)
                    self.assertIsNotNone(extracted, f"missing regular file payload for {path}")
                    assert extracted is not None
                    tar_hashes[path] = hashlib.sha256(extracted.read()).hexdigest()
                if member.isdir():
                    dirs.append(path)

        listing = subprocess.run(
            [self.debugfs, "-f", "-", self.rootfs],
            input="".join(f'ls -p "{d}"\n' for d in dirs),
            env=_tool_env(),
            check=True,
            text=True,
            capture_output=True,
        ).stdout
        ext4_tree: dict[str, tuple[int, int, int, int]] = {}
        inode_paths: dict[str, set[str]] = {}
        # Each command is echoed before its listing; entries are
        # /inode/mode/uid/gid/name/size/ with an empty size for directories.
        sections = re.split(r"^debugfs: +ls -p .*\n", listing, flags=re.MULTILINE)[1:]
        for parent, section in zip(dirs, sections, strict=True):
            for line in section.splitlines():
                if not line:
                    continue
                _, inode, mode, uid, gid, name, size, _ = line.split("/")
                if name == ".." or name == "lost+found" or inode == "0":
                    continue
                path = posixpath.normpath(posixpath.join(parent, name))
                ext4_tree[path] = (int(mode, 8), int(uid), int(gid), int(size or 0))
                if name != "." and not stat.S_ISDIR(int(mode, 8)):
                    inode_paths.setdefault(inode, set()).add(path)

        self.assertEqual(tar_tree, ext4_tree)
        self.assertCountEqual(
            tar_links.values(), [paths for paths in inode_paths.values() if len(paths) > 1]
        )

        with tempfile.TemporaryDirectory(prefix="verify-seed-ext4-dump-") as dump_tmp:
            dump_root = Path(dump_tmp)
            subprocess.run(
                [self.debugfs, "-R", f"rdump / {dump_root}", self.rootfs],
                env=_tool_env(),
                check=True,
                text=True,
                capture_output=True,
            )
            ext4_symlinks = {
                path: os.readlink(dump_root / path.lstrip("/")) for path in tar_symlinks
            }
            self.assertEqual(tar_symlinks, ext4_symlinks)

            ext4_hashes = {
                path: hashlib.sha256((dump_root / path.lstrip("/")).read_bytes()).hexdigest()
                for path in tar_hashes
            }
            self.assertEqual(tar_hashes, ext4_hashes)

    def test_docs_keep_only_license_notices(self) -> None:
        with tarfile.open(_resolve_runfile(os.environ["SEED_ROOTFS_TAR"]), "r:") as tf:
            docs = {
                path: member
                for member in tf
                if (path := posixpath.normpath("/" + member.name)).startswith("/usr/share/doc/")
            }
        self.assertIn("/usr/share/doc/openssh-client/copyright", docs)
        self.assertEqual(docs["/usr/share/doc/openssh-server"].linkname, "openssh-client")
        self.assertEqual(
            [
                path
                for path, member in docs.items()
                if not re.fullmatch(
                    r"/usr/share/doc/[^/]+/(copyright|(?i:NOTICE)[^/]*)", path
                )
                and not (
                    posixpath.dirname(path) == "/usr/share/doc"
                    and (member.isdir() or member.issym())
                )
            ],
            [],
        )

    def test_dpkg_database_registers_unpacked_packages(self) -> None:
        with tarfile.open(_resolve_runfile(os.environ["SEED_ROOTFS_TAR"]), "r:") as tf:
            names = set(tf.getnames())

            def read(path: str) -> str:
                stream = tf.extractfile(path)
                assert stream is not None, path
                return stream.read().decode()

            self.assertEqual(read("./var/lib/dpkg/info/format"), "1\n")
            records = {}
            for paragraph in read("./var/lib/dpkg/status").split("\n\n"):
                fields = dict(
                    line.split(": ", 1) for line in paragraph.splitlines() if ": " in line
                )
                if "Package" in fields:
                    records[fields["Package"]] = fields
            # The seed must be a consistent install for apt-get to add packages on top.
            self.assertEqual(_unmet_dependencies(records), [])
            # libc6 is only a transitive dependency of the requested packages.
            libc = records["libc6"]
            self.assertEqual(libc["Status"], "install ok installed")
            libc_list = read(f"./var/lib/dpkg/info/libc6:{libc['Architecture']}.list")
            self.assertRegex(libc_list, r"(?m)^/usr/lib/[a-z0-9_]+-linux-gnu/libc\.so\.6$")

            registered = {
                name.removeprefix("./var/lib/dpkg/info/").removesuffix(".list").split(":")[0]
                for name in names
                if name.startswith("./var/lib/dpkg/info/") and name.endswith(".list")
            }
            self.assertEqual(registered, set(records))
            for package, fields in records.items():
                qualified = f"{package}:{fields['Architecture']}"
                with self.subTest(package=package):
                    self.assertTrue(
                        {
                            f"./var/lib/dpkg/info/{package}.list",
                            f"./var/lib/dpkg/info/{qualified}.list",
                        }
                        & names
                    )

    def test_critical_permissions_and_ownership(self) -> None:
        checks = [
            ("/usr/lib/cargo/bin/sudo", "regular", "04755", "0", "0"),
            ("/etc/sudoers", "regular", "0440", "0", "0"),
            ("/etc/sudoers.d/user", "regular", "0440", "0", "0"),
            ("/home/user", "directory", "0755", "2000", "2000"),
            ("/home/user/.ssh", "directory", "0700", "2000", "2000"),
            ("/home/user/workspace", "directory", "0755", "2000", "2000"),
            ("/root", "directory", "0700", "0", "0"),
            ("/root/.ssh", "directory", "0700", "0", "0"),
            ("/etc/shadow", "regular", "0640", "0", "42"),
            ("/etc/gshadow", "regular", "0640", "0", "42"),
            ("/tmp", "directory", "01777", "0", "0"),
            ("/var/tmp", "directory", "01777", "0", "0"),
            ("/usr/local/bin/spaced", "regular", "0755", "0", "0"),
            ("/usr/local/bin/spaced-svc", "regular", "0755", "0", "0"),
            ("/usr/local/sbin/space-configure-apt-mirror", "regular", "0755", "0", "0"),
        ]
        for path, want_type, want_mode, want_uid, want_gid in checks:
            with self.subTest(path=path):
                st = _stat_inode(self.debugfs, self.rootfs, path)
                self.assertEqual(st.get("type"), want_type, f"{path} type mismatch: {st}")
                self.assertEqual(st.get("mode"), want_mode, f"{path} mode mismatch: {st}")
                self.assertEqual(st.get("uid"), want_uid, f"{path} uid mismatch: {st}")
                self.assertEqual(st.get("gid"), want_gid, f"{path} gid mismatch: {st}")

    def test_sudo_resolves_to_setuid_binary(self) -> None:
        resolved, st = _resolve_symlink_chain(self.debugfs, self.rootfs, "/usr/bin/sudo")
        self.assertEqual(resolved, "/usr/lib/cargo/bin/sudo")
        self.assertEqual(st.get("type"), "regular", f"/usr/bin/sudo target type mismatch: {st}")
        self.assertEqual(st.get("mode"), "04755", f"/usr/bin/sudo target mode mismatch: {st}")
        self.assertEqual(st.get("uid"), "0", f"/usr/bin/sudo target uid mismatch: {st}")
        self.assertEqual(st.get("gid"), "0", f"/usr/bin/sudo target gid mismatch: {st}")

    def test_dev_vsock_node(self) -> None:
        st = _stat_inode(self.debugfs, self.rootfs, "/dev/vsock")
        self.assertEqual(st.get("type"), "character")
        self.assertEqual(st.get("mode"), "0666")
        self.assertEqual(st.get("uid"), "0")
        self.assertEqual(st.get("gid"), "0")
        self.assertEqual(st.get("dev"), "10:241")

    def test_required_files_and_units_present(self) -> None:
        required = [
            "/bin",
            "/sbin",
            "/lib",
            "/lib64",
            "/usr/bin/bash",
            "/usr/bin/sh",
            "/usr/bin/apt-get",
            "/usr/bin/dpkg",
            "/usr/bin/awk",
            "/usr/bin/nawk",
            "/usr/bin/which",
            "/usr/bin/pager",
            "/usr/sbin/rmt",
            "/etc/alternatives/awk",
            "/etc/apt/sources.list.d/ubuntu.sources",
            "/usr/share/keyrings/ubuntu-archive-keyring.gpg",
            "/var/lib/apt/lists/partial",
            "/var/cache/apt/archives/partial",
            "/var/lib/dpkg/status",
            "/usr/bin/tar",
            "/usr/bin/python3",
            "/usr/bin/sleep",
            "/usr/bin/gnusleep",
            "/usr/bin/sudo",
            "/etc/alternatives/sudo",
            "/usr/bin/ip",
            "/usr/bin/ss",
            "/usr/bin/curl",
            "/usr/bin/ssh-keygen",
            "/usr/sbin/sshd",
            "/usr/sbin/init",
            "/usr/lib/systemd/systemd",
            "/etc/passwd",
            "/etc/group",
            "/etc/environment",
            "/etc/nsswitch.conf",
            "/etc/os-release",
            "/etc/machine-id",
            "/etc/fstab",
            "/etc/hostname",
            "/etc/hosts",
            "/etc/resolv.conf",
            "/etc/ssh/sshd_config",
            "/etc/pam.d/common-auth",
            "/etc/pam.d/common-account",
            "/etc/pam.d/common-session",
            "/etc/pam.d/common-session-noninteractive",
            "/etc/pam.d/common-password",
            "/etc/spaced/version",
            "/etc/spaced/compatibility-family",
            "/etc/systemd/system/space.target",
            "/etc/systemd/system/spaced.service",
            "/etc/systemd/system/space-workloads.service",
            "/etc/systemd/system/space-user-sessions.service",
            "/etc/systemd/system/space.slice",
            "/etc/systemd/system/space-sessions.slice",
            "/etc/systemd/system/default.target",
            "/etc/systemd/system/space.target.wants/spaced.service",
            "/etc/systemd/system/ssh.service.d/00-space-sessions.conf",
            "/etc/systemd/journald.conf.d/00-volatile.conf",
            "/etc/tmpfiles.d/systemd-nologin.conf",
            "/etc/ssl/certs/ca-certificates.crt",
        ]
        for path in required:
            with self.subTest(path=path):
                st = _stat_inode(self.debugfs, self.rootfs, path)
                if path == "/etc/ssl/certs/ca-certificates.crt":
                    self.assertGreater(int(st.get("size", "0")), 10_000)
                elif path == "/var/lib/dpkg/status":
                    self.assertGreater(int(st.get("size", "0")), 1_000)


if __name__ == "__main__":
    unittest.main()
