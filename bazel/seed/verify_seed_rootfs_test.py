"""Integration checks for the Bazel-built Firecracker seed rootfs.ext4 image.

Runs hermetic e2fsck and debugfs against //bazel/seed:rootfs to verify
filesystem integrity, ownership, setuid bits, special permissions, systemd
units, guest binaries, CA bundle, and /dev/vsock.
"""

from __future__ import annotations

import os
import re
import subprocess
import unittest


def _stat_inode(debugfs_bin: str, rootfs: str, path: str) -> dict[str, str]:
    proc = subprocess.run(
        [debugfs_bin, "-R", f"stat {path}", rootfs],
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
    return info


class VerifySeedRootfsTest(unittest.TestCase):
    def setUp(self) -> None:
        if "TEST_SRCDIR" not in os.environ and not os.environ.get("SEED_ROOTFS"):
            self.skipTest(
                "requires Bazel-built seed rootfs "
                "(run via bazel test //bazel/seed:verify_seed_rootfs_test)"
            )
        self.rootfs = os.environ["SEED_ROOTFS"]
        self.debugfs = os.environ["DEBUGFS_BIN"]
        self.e2fsck = os.environ["E2FSCK_BIN"]

    def test_e2fsck_clean(self) -> None:
        proc = subprocess.run(
            [self.e2fsck, "-fn", self.rootfs],
            text=True,
            capture_output=True,
        )
        self.assertEqual(
            proc.returncode,
            0,
            f"e2fsck -fn failed (rc={proc.returncode}):\n{proc.stdout}\n{proc.stderr}",
        )

    def test_critical_permissions_and_ownership(self) -> None:
        checks = [
            ("/usr/bin/sudo", "regular", "04755", "0", "0"),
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
            "/usr/bin/ip",
            "/usr/bin/ss",
            "/usr/bin/curl",
            "/usr/bin/ssh-keygen",
            "/usr/sbin/sshd",
            "/usr/sbin/init",
            "/usr/lib/systemd/systemd",
            "/etc/passwd",
            "/etc/group",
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
            "/etc/systemd/system/sockets.target.wants/ssh.socket",
            "/etc/systemd/system/ssh.socket.d/00-space-fast-boot.conf",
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
