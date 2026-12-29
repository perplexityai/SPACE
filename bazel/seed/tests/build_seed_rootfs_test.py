"""Unit tests for the hermetic Firecracker seed rootfs builder."""

from __future__ import annotations

import hashlib
import io
import json
import os
import tarfile
import tempfile
import unittest
from pathlib import Path

import build_seed_rootfs
try:
    import usrmerge_lib
except ImportError:  # pragma: no cover - allows standalone pytest invocation from repo root
    from bazel.usrmerge import usrmerge_lib
import write_seed_manifest

try:
    from python.runfiles import Runfiles
except ImportError:  # pragma: no cover
    Runfiles = None


class BuildSeedRootfsTest(unittest.TestCase):
    def test_rewrite_usrmerge_path(self) -> None:
        self.assertIs(build_seed_rootfs.rewrite_usrmerge_path, usrmerge_lib.rewrite_usrmerge_path)
        self.assertIs(build_seed_rootfs.is_pruned_path, usrmerge_lib.is_pruned_path)
        self.assertEqual(build_seed_rootfs.rewrite_usrmerge_path("./bin/ip"), "./usr/bin/ip")
        self.assertEqual(build_seed_rootfs.rewrite_usrmerge_path("./sbin/tc"), "./usr/sbin/tc")
        self.assertEqual(
            build_seed_rootfs.rewrite_usrmerge_path("./lib/x86_64-linux-gnu/libc.so.6"),
            "./usr/lib/x86_64-linux-gnu/libc.so.6",
        )
        self.assertEqual(
            build_seed_rootfs.rewrite_usrmerge_path("./lib64/ld-linux-x86-64.so.2"),
            "./usr/lib64/ld-linux-x86-64.so.2",
        )
        self.assertEqual(build_seed_rootfs.rewrite_usrmerge_path("./etc/sudoers"), "./etc/sudoers")

    def test_static_rootfs_files_manifest_matches_disk(self) -> None:
        files_dir = build_seed_rootfs.default_rootfs_files_dir()
        on_disk = {
            p.relative_to(files_dir).as_posix()
            for p in files_dir.rglob("*")
            if p.is_file()
        }
        in_manifest = {rel for rel, _, _, _ in build_seed_rootfs._STATIC_ROOTFS_FILES}
        self.assertEqual(on_disk, in_manifest)
        self.assertIn(
            "Subsystem\tsftp\t/usr/lib/openssh/sftp-server\n",
            (files_dir / "etc/ssh/sshd_config").read_text(encoding="utf-8"),
        )
        self.assertIn(
            "auth\t[success=1 default=ignore]\tpam_unix.so nullok\n",
            (files_dir / "etc/pam.d/common-auth").read_text(encoding="utf-8"),
        )

    def test_parse_workspace_version_and_compat_family(self) -> None:
        cargo_toml = """
[workspace]
members = ["crates/*"]

[workspace.package]
edition = "2024"
version = "0.8.2"
"""
        version = build_seed_rootfs.parse_workspace_version(cargo_toml)
        self.assertEqual(version, "0.8.2")
        self.assertEqual(build_seed_rootfs.spaced_compatibility_family(version), "0.8")
        self.assertEqual(build_seed_rootfs.spaced_compatibility_family("0.0.7"), "0.0.7")
        self.assertEqual(build_seed_rootfs.spaced_compatibility_family("1.4.2-rc.1"), "1")

    def test_generated_spaced_version_matches_cargo_toml(self) -> None:
        # The seed's /etc/spaced/version comes from //bazel/core:version.bzl so
        # downstream modules can build it; it must track the Cargo workspace.
        if "SPACED_VERSION_FILE" not in os.environ:
            self.skipTest("requires Bazel runfiles")
        runfiles = Runfiles.Create()
        cargo_toml = Path(runfiles.Rlocation(os.environ["CARGO_TOML"]))
        version_file = Path(runfiles.Rlocation(os.environ["SPACED_VERSION_FILE"]))
        self.assertEqual(
            version_file.read_text(encoding="utf-8"),
            build_seed_rootfs.parse_workspace_version(cargo_toml.read_text(encoding="utf-8")) + "\n",
        )

    def test_extract_overlay_and_debugfs_fixups(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            apt_tar = tmp_path / "apt.tar"
            with tarfile.open(apt_tar, "w") as tf:
                # Setuid sudo-rs binary (Ubuntu 26.04 alternatives target)
                sudo_info = tarfile.TarInfo("./usr/lib/cargo/bin/sudo")
                sudo_data = b"ELF-sudo"
                sudo_info.size = len(sudo_data)
                sudo_info.mode = 0o4755
                sudo_info.uid = 0
                sudo_info.gid = 0
                tf.addfile(sudo_info, io.BytesIO(sudo_data))

                # Unpatched /etc/sudoers (mode 0644 in deb before postinst)
                sudoers_info = tarfile.TarInfo("./etc/sudoers")
                sudoers_data = b"root ALL=(ALL:ALL) ALL\n"
                sudoers_info.size = len(sudoers_data)
                sudoers_info.mode = 0o644
                tf.addfile(sudoers_info, io.BytesIO(sudoers_data))

                # Top-level usrmerge symlink from base-files (must not become self-symlink)
                lib_sym = tarfile.TarInfo("./lib")
                lib_sym.type = tarfile.SYMTYPE
                lib_sym.linkname = "./usr/lib"
                tf.addfile(lib_sym)

                # Library under /lib that must be merged into /usr/lib
                libc_info = tarfile.TarInfo("./lib/x86_64-linux-gnu/libc.so.6")
                libc_data = b"ELF-libc"
                libc_info.size = len(libc_data)
                libc_info.mode = 0o755
                tf.addfile(libc_info, io.BytesIO(libc_data))

                # Legacy /bin/ip path that must be merged into /usr/bin/ip
                ip_info = tarfile.TarInfo("./bin/ip")
                ip_data = b"ELF-ip"
                ip_info.size = len(ip_data)
                ip_info.mode = 0o755
                tf.addfile(ip_info, io.BytesIO(ip_data))

                # Debian alternatives targets (mawk -> awk/nawk, which.debianutils -> which)
                mawk_info = tarfile.TarInfo("./usr/bin/mawk")
                mawk_data = b"ELF-mawk"
                mawk_info.size = len(mawk_data)
                mawk_info.mode = 0o755
                tf.addfile(mawk_info, io.BytesIO(mawk_data))

                which_info = tarfile.TarInfo("./usr/bin/which.debianutils")
                which_data = b"#!/bin/sh\n"
                which_info.size = len(which_data)
                which_info.mode = 0o755
                tf.addfile(which_info, io.BytesIO(which_data))

                # Docs are pruned except the license notice, which another
                # package can share through a doc directory symlink.
                for doc_name in ("README", "changelog.Debian.gz", "copyright"):
                    doc_info = tarfile.TarInfo(f"./usr/share/doc/sudo/{doc_name}")
                    doc_data = b"docs"
                    doc_info.size = len(doc_data)
                    tf.addfile(doc_info, io.BytesIO(doc_data))
                doc_link = tarfile.TarInfo("./usr/share/doc/sudo-common")
                doc_link.type = tarfile.SYMTYPE
                doc_link.linkname = "sudo"
                tf.addfile(doc_link)

            staging = tmp_path / "staging"
            staging.mkdir()
            meta: dict[str, build_seed_rootfs.InodeMeta] = {}

            build_seed_rootfs.extract_tar_usrmerge(apt_tar, staging, meta)
            build_seed_rootfs.populate_base_overlay(staging, meta)

            # Base overlay must not embed spaced binaries or version metadata.
            self.assertFalse((staging / "usr/local/bin/spaced").exists())
            self.assertFalse((staging / "usr/local/bin/spaced-svc").exists())
            self.assertFalse((staging / "etc/spaced/version").exists())
            self.assertTrue((staging / "usr/local/bin").is_dir())
            self.assertTrue((staging / "etc/spaced").is_dir())

            # Usrmerge symlink intact and /bin/ip moved to /usr/bin/ip
            self.assertTrue((staging / "bin").is_symlink())
            self.assertEqual((staging / "bin").readlink().as_posix(), "usr/bin")
            self.assertTrue((staging / "usr/bin/ip").is_file())
            self.assertEqual(
                [p.name for p in (staging / "usr/share/doc/sudo").iterdir()], ["copyright"]
            )
            self.assertEqual(
                (staging / "usr/share/doc/sudo-common/copyright").read_bytes(), b"docs"
            )

            # Debian update-alternatives symlinks created for present targets
            self.assertEqual(
                (staging / "usr/bin/awk").readlink().as_posix(),
                "/etc/alternatives/awk",
            )
            self.assertEqual(
                (staging / "etc/alternatives/awk").readlink().as_posix(),
                "/usr/bin/mawk",
            )
            self.assertEqual(
                (staging / "usr/bin/which").readlink().as_posix(),
                "/etc/alternatives/which",
            )
            self.assertEqual(
                (staging / "etc/alternatives/which").readlink().as_posix(),
                "/usr/bin/which.debianutils",
            )
            self.assertEqual(
                (staging / "usr/bin/sudo").readlink().as_posix(),
                "/etc/alternatives/sudo",
            )
            self.assertEqual(
                (staging / "etc/alternatives/sudo").readlink().as_posix(),
                "/usr/lib/cargo/bin/sudo",
            )
            self.assertEqual(
                (staging / "usr/bin/sudoedit").readlink().as_posix(),
                "/etc/alternatives/sudoedit",
            )
            self.assertEqual(
                (staging / "etc/alternatives/sudoedit").readlink().as_posix(),
                "/usr/lib/cargo/bin/sudo",
            )

            # Guest apt/dpkg configuration and directories present
            self.assertTrue((staging / "etc/apt/sources.list.d/ubuntu.sources").is_file())
            self.assertTrue((staging / "var/lib/apt/lists/partial").is_dir())
            self.assertTrue((staging / "var/cache/apt/archives/partial").is_dir())
            self.assertTrue((staging / "var/lib/dpkg/status").is_file())

            # Critical metadata recorded accurately
            self.assertEqual(meta["usr/lib/cargo/bin/sudo"].mode, 0o4755)
            self.assertEqual(meta["etc/sudoers"].mode, 0o440)
            self.assertEqual(meta["etc/sudoers.d/user"].mode, 0o440)
            self.assertEqual(meta["etc/shadow"].mode, 0o640)
            self.assertEqual(meta["etc/shadow"].gid, 42)
            self.assertEqual(meta["home/user"].uid, 2000)
            self.assertEqual(meta["home/user"].gid, 2000)
            self.assertEqual(meta["tmp"].mode, 0o1777)

            fixups = build_seed_rootfs.generate_debugfs_fixups(staging, meta)
            joined = "\n".join(fixups)
            self.assertIn('sif "/usr/lib/cargo/bin/sudo" mode 0104755', joined)
            self.assertIn('sif "/etc/sudoers" mode 0100440', joined)
            self.assertIn('sif "/etc/shadow" gid 42', joined)
            self.assertIn('sif "/etc/shadow" mode 0100640', joined)
            self.assertIn('sif "/home/user" uid 2000', joined)
            self.assertIn('sif "/home/user" gid 2000', joined)
            self.assertIn("mknod vsock c 10 241", joined)
            self.assertIn("sif /dev/vsock mode 020666", joined)

    def test_tar_outputs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            apt_tar = tmp_path / "apt.tar"
            with tarfile.open(apt_tar, "w") as tf:
                for name, mode, gid in (
                    ("./usr/lib/cargo/bin/sudo", 0o4755, 0),
                    ("./usr/bin/ssh-agent", 0o2755, 101),
                ):
                    info = tarfile.TarInfo(name)
                    info.size, info.mode, info.gid, info.mtime = 3, mode, gid, 12345
                    tf.addfile(info, io.BytesIO(b"ELF"))
                status = tarfile.TarInfo("./var/lib/dpkg/status")
                status.size = len(b"Package: requested\n")
                tf.addfile(status, io.BytesIO(b"Package: requested\n"))
                link = tarfile.TarInfo("./usr/bin/agent-link")
                link.type = tarfile.LNKTYPE
                link.linkname = "./usr/bin/ssh-agent"
                tf.addfile(link)
            cacerts_tar = tmp_path / "cacerts.tar"
            with tarfile.open(cacerts_tar, "w"):
                pass
            dpkg_database = tmp_path / "dpkg.tar"
            with tarfile.open(dpkg_database, "w") as tf:
                status = tarfile.TarInfo("./var/lib/dpkg/status")
                status.size = len(b"Package: resolved\n")
                tf.addfile(status, io.BytesIO(b"Package: resolved\n"))
            spaced = tmp_path / "spaced-input"
            spaced.write_bytes(b"spaced")
            spaced_svc = tmp_path / "spaced-svc-input"
            spaced_svc.write_bytes(b"spaced-svc")
            version = tmp_path / "version-input"
            version.write_text("0.8.2\n", encoding="utf-8")

            outputs = []
            for run in ("1", "2"):
                base = tmp_path / f"base{run}.tar"
                rootfs = tmp_path / f"rootfs{run}.tar"
                build_seed_rootfs.build_base_tar(
                    apt_tar=apt_tar,
                    cacerts_tar=cacerts_tar,
                    dpkg_database=dpkg_database,
                    output_path=base,
                )
                build_seed_rootfs.overlay_tar(
                    base_tar=base,
                    spaced_bin=spaced,
                    spaced_svc_bin=spaced_svc,
                    spaced_version_file=version,
                    output_path=rootfs,
                )
                outputs.append((base.read_bytes(), rootfs.read_bytes()))
                # Host timestamps and modes must not reach the archive.
                for path in (spaced, spaced_svc):
                    os.utime(path, (1, 1))
                    path.chmod(0o600)
            self.assertEqual(outputs[0], outputs[1])

            with tarfile.open(base) as tf:
                base_members = tf.getmembers()
                # The full dpkg database wins over the requested-only status in apt_tar.
                self.assertEqual(
                    tf.extractfile("./var/lib/dpkg/status").read(), b"Package: resolved\n"
                )
            names = [m.name for m in base_members]
            self.assertEqual(names, sorted(set(names)))
            self.assertEqual(
                {(m.mtime, m.uname, m.gname) for m in base_members}, {(1700000000, "", "")}
            )
            by_name = {m.name: m for m in base_members}
            sudo = by_name["./usr/lib/cargo/bin/sudo"]
            self.assertEqual((sudo.mode, sudo.uid, sudo.gid), (0o4755, 0, 0))
            # The first path in sort order carries the data of a hard-linked inode.
            first = by_name["./usr/bin/agent-link"]
            second = by_name["./usr/bin/ssh-agent"]
            self.assertTrue(first.isreg())
            self.assertEqual((first.mode, first.gid), (0o2755, 101))
            self.assertTrue(second.islnk())
            self.assertEqual(second.linkname, first.name)
            home = by_name["./home/user"]
            self.assertEqual((home.mode, home.uid, home.gid), (0o755, 2000, 2000))
            self.assertEqual(by_name["./usr/bin/sudo"].linkname, "/etc/alternatives/sudo")
            self.assertEqual(by_name["./etc/systemd/system/tmp.mount"].linkname, "/dev/null")
            vsock = by_name["./dev/vsock"]
            self.assertTrue(vsock.ischr())
            self.assertEqual(
                (vsock.devmajor, vsock.devminor, vsock.mode, vsock.uid, vsock.gid),
                (10, 241, 0o666, 0, 0),
            )

            with tarfile.open(rootfs) as tf:
                members = tf.getmembers()
                self.assertEqual([m.name for m in members[: len(names)]], names)
                self.assertEqual(
                    {
                        m.name: (m.mode, m.uid, m.gid, m.mtime, tf.extractfile(m).read())
                        for m in members[len(names) :]
                    },
                    {
                        "./usr/local/bin/spaced": (0o755, 0, 0, 1700000000, b"spaced"),
                        "./usr/local/bin/spaced-svc": (0o755, 0, 0, 1700000000, b"spaced-svc"),
                        "./etc/spaced/version": (0o644, 0, 0, 1700000000, b"0.8.2\n"),
                        "./etc/spaced/compatibility-family": (0o644, 0, 0, 1700000000, b"0.8\n"),
                    },
                )

            # Overlaying an already-overlaid tar replaces members, never duplicates them.
            again = tmp_path / "again.tar"
            build_seed_rootfs.overlay_tar(
                base_tar=rootfs,
                spaced_bin=spaced,
                spaced_svc_bin=spaced_svc,
                spaced_version_file=version,
                output_path=again,
            )
            self.assertEqual(again.read_bytes(), rootfs.read_bytes())

    def test_populate_base_overlay_arm64_uses_ubuntu_ports(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            staging = Path(tmp) / "staging"
            staging.mkdir()
            meta: dict[str, build_seed_rootfs.InodeMeta] = {}
            build_seed_rootfs.populate_base_overlay(staging, meta, arch="arm64")

            sources = (staging / "etc/apt/sources.list.d/ubuntu.sources").read_text(
                encoding="utf-8"
            )
            self.assertIn("URIs: http://ports.ubuntu.com/ubuntu-ports/", sources)
            self.assertNotIn("archive.ubuntu.com", sources)
            self.assertNotIn("security.ubuntu.com", sources)

    def test_mke2fs_determinism_settings(self) -> None:
        default_env = build_seed_rootfs.mke2fs_env({"PATH": "/usr/bin"})
        self.assertEqual(default_env["E2FSPROGS_FAKE_TIME"], build_seed_rootfs._FIXED_EXT4_TIME)
        self.assertEqual(default_env["SOURCE_DATE_EPOCH"], str(build_seed_rootfs._FIXED_EXT4_TIME))
        self.assertEqual(default_env["TZ"], "UTC")
        self.assertEqual(default_env["LC_ALL"], "C")
        self.assertNotIn("MKE2FS_CONFIG", default_env)
        self.assertNotIn("E2FSCK_CONFIG", default_env)

        env = build_seed_rootfs.mke2fs_env(
            {"PATH": "/usr/bin"},
            mke2fs_config=Path("/tmp/mke2fs.conf"),
            e2fsck_config=Path("/tmp/e2fsck.conf"),
        )
        self.assertEqual(env["E2FSPROGS_FAKE_TIME"], build_seed_rootfs._FIXED_EXT4_TIME)
        self.assertEqual(env["SOURCE_DATE_EPOCH"], str(build_seed_rootfs._FIXED_EXT4_TIME))
        self.assertEqual(env["TZ"], "UTC")
        self.assertEqual(env["LC_ALL"], "C")
        self.assertEqual(env["MKE2FS_CONFIG"], "/tmp/mke2fs.conf")
        self.assertEqual(env["E2FSCK_CONFIG"], "/tmp/e2fsck.conf")
        self.assertEqual(build_seed_rootfs._FIXED_EXT4_LAST_CHECK, "20231114221320")

        self.assertEqual(
            build_seed_rootfs._quote_debugfs_path(r'/etc/system-systemd\x2dcryptsetup.slice'),
            r'"/etc/system-systemd\x2dcryptsetup.slice"',
        )
        self.assertEqual(
            build_seed_rootfs._quote_debugfs_path('/tmp/a"b'),
            '"/tmp/a""b"',
        )

        cmd = build_seed_rootfs.mke2fs_command(
            Path("/bin/mke2fs"), Path("/tmp/staging"), Path("/tmp/rootfs.ext4")
        )
        ext_idx = cmd.index("-E")
        ext_opts = cmd[ext_idx + 1].split(",")
        self.assertIn("root_owner=0:0", ext_opts)
        self.assertIn(f"hash_seed={build_seed_rootfs._FIXED_EXT4_HASH_SEED}", ext_opts)

    def test_write_seed_manifest_is_deterministic(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            rootfs = tmp_path / "rootfs.ext4"
            payload = b"immutable-seed-rootfs-payload\n"
            rootfs.write_bytes(payload)
            expected_sha = hashlib.sha256(payload).hexdigest()

            sha_out_1 = tmp_path / "run1" / "rootfs.ext4.sha256"
            manifest_out_1 = tmp_path / "run1" / "seed-manifest.json"
            sha_out_2 = tmp_path / "run2" / "rootfs.ext4.sha256"
            manifest_out_2 = tmp_path / "run2" / "seed-manifest.json"

            digest_1, manifest_1 = write_seed_manifest.write_seed_artifacts(
                rootfs_path=rootfs,
                arch="amd64",
                sha256_out=sha_out_1,
                manifest_out=manifest_out_1,
            )
            digest_2, manifest_2 = write_seed_manifest.write_seed_artifacts(
                rootfs_path=rootfs,
                arch="amd64",
                sha256_out=sha_out_2,
                manifest_out=manifest_out_2,
            )

            self.assertEqual(digest_1, expected_sha)
            self.assertEqual(digest_1, digest_2)
            self.assertEqual(manifest_1, manifest_2)
            self.assertEqual(
                sha_out_1.read_text(encoding="utf-8"),
                f"{expected_sha}  rootfs.ext4\n",
            )
            self.assertEqual(
                sha_out_1.read_bytes(),
                sha_out_2.read_bytes(),
            )
            self.assertEqual(
                manifest_out_1.read_bytes(),
                manifest_out_2.read_bytes(),
            )

            parsed = json.loads(manifest_out_1.read_text(encoding="utf-8"))
            self.assertEqual(
                parsed,
                {
                    "schema_version": 1,
                    "immutable": True,
                    "arch": "amd64",
                    "rootfs_file": "rootfs.ext4",
                    "rootfs_sha256": expected_sha,
                },
            )

    def test_find_e2fsprogs_bins_direct_paths(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            names = ("mkfs.ext4", "debugfs", "e2fsck", "resize2fs", "dumpe2fs", "tune2fs")
            paths = []
            for name in names:
                p = tmp_path / name
                p.write_bytes(b"")
                paths.append(str(p))

            found = build_seed_rootfs._find_e2fsprogs_bins(paths)
            self.assertEqual(
                set(found.keys()),
                {"mke2fs", "debugfs", "e2fsck", "resize2fs", "dumpe2fs", "tune2fs"},
            )
            self.assertEqual(found["mke2fs"], tmp_path / "mkfs.ext4")

            overlay_only = build_seed_rootfs._find_e2fsprogs_bins(
                [p for p in paths if not p.endswith("mkfs.ext4")],
                required=build_seed_rootfs._OVERLAY_REQUIRED_E2FSPROGS,
            )
            self.assertEqual(
                set(overlay_only.keys()),
                {"debugfs", "e2fsck", "resize2fs", "dumpe2fs", "tune2fs"},
            )

    def test_overlay_debugfs_commands_and_sizing(self) -> None:
        cmds = build_seed_rootfs.generate_overlay_debugfs_commands(
            spaced_bin=Path("/tmp/spaced"),
            spaced_svc_bin=Path("/tmp/spaced-svc"),
            version_file=Path("/tmp/version"),
            compat_family_file=Path("/tmp/compatibility-family"),
        )
        joined = "\n".join(cmds)
        self.assertIn('write "/tmp/spaced" "/usr/local/bin/spaced"', joined)
        self.assertIn('sif "/usr/local/bin/spaced" mode 0100755', joined)
        self.assertIn('write "/tmp/spaced-svc" "/usr/local/bin/spaced-svc"', joined)
        self.assertIn('sif "/usr/local/bin/spaced-svc" mode 0100755', joined)
        self.assertIn('write "/tmp/version" "/etc/spaced/version"', joined)
        self.assertIn('sif "/etc/spaced/version" mode 0100644', joined)
        self.assertIn(
            'write "/tmp/compatibility-family" "/etc/spaced/compatibility-family"',
            joined,
        )
        self.assertIn('sif "/etc/spaced/compatibility-family" mode 0100644', joined)

        # Target size must be block-aligned and include base + payload + headroom.
        target = build_seed_rootfs.compute_overlay_target_size(
            block_count=1000,
            block_size=4096,
            payload_bytes=5000,
            headroom_bytes=4096 * 10,
        )
        self.assertEqual(target % 4096, 0)
        self.assertEqual(target, (1000 + 12) * 4096)


if __name__ == "__main__":
    unittest.main()
