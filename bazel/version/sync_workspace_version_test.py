from __future__ import annotations

import os
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import sync_workspace_version as sync

try:
    from python.runfiles import Runfiles
except ImportError:  # pragma: no cover - plain unittest outside Bazel
    Runfiles = None

_LOCK = """\
version = 4

[[package]]
name = "pplx-space-a"
version = "0.1.0"
dependencies = [
 "yoke-derive",
]

[[package]]
name = "yoke-derive"
version = "0.1.0"
source = "registry+https://github.com/rust-lang/crates.io-index"
checksum = "00"
"""

_FUZZ_LOCK = """\
version = 4

[[package]]
name = "pplx-space-a"
version = "0.1.0"

[[package]]
name = "space-fuzz"
version = "0.0.0"
"""


def _write_repo(root: Path) -> None:
    files = {
        sync.VERSION_BZL: '"""doc"""\n\nWORKSPACE_VERSION = "0.1.0"\n',
        sync.CARGO_TOML: (
            '[workspace]\nmembers = ["a"]\n\n[workspace.package]\nversion = "0.1.0"\nedition = "2024"\n\n'
            '[workspace.dependencies]\nfoo = { version = "1.0" }\n'
        ),
        sync.MODULE_BAZEL: (
            'module(\n    name = "space",\n    version = "0.1.0",\n)\n\nbazel_dep(name = "x", version = "1.0")\n'
        ),
        sync.CARGO_LOCK: _LOCK,
        sync.FUZZ_CARGO_LOCK: _FUZZ_LOCK,
    }
    for path, content in files.items():
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_text(content, encoding="utf-8")


class SyncWorkspaceVersionTest(unittest.TestCase):
    def test_set_rewrites_every_generated_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root)
            self.assertEqual(sync.sync(root, None, check=True), [])

            stale = sync.sync(root, "0.2.0", check=False)

            self.assertCountEqual(
                stale,
                [sync.VERSION_BZL, sync.CARGO_TOML, sync.MODULE_BAZEL, sync.CARGO_LOCK, sync.FUZZ_CARGO_LOCK],
            )
            self.assertIn('WORKSPACE_VERSION = "0.2.0"', (root / sync.VERSION_BZL).read_text())
            cargo = (root / sync.CARGO_TOML).read_text()
            self.assertIn('[workspace.package]\nversion = "0.2.0"', cargo)
            self.assertIn('foo = { version = "1.0" }', cargo)
            module = (root / sync.MODULE_BAZEL).read_text()
            self.assertIn('    version = "0.2.0",', module)
            self.assertIn('bazel_dep(name = "x", version = "1.0")', module)
            lock = (root / sync.CARGO_LOCK).read_text()
            self.assertIn('name = "pplx-space-a"\nversion = "0.2.0"', lock)
            self.assertIn('name = "yoke-derive"\nversion = "0.1.0"', lock)
            fuzz = (root / sync.FUZZ_CARGO_LOCK).read_text()
            self.assertIn('name = "pplx-space-a"\nversion = "0.2.0"', fuzz)
            self.assertIn('name = "space-fuzz"\nversion = "0.0.0"', fuzz)
            self.assertEqual(sync.sync(root, None, check=True), [])

    def test_check_reports_hand_edited_drift_without_writing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root)
            cargo = root / sync.CARGO_TOML
            cargo.write_text(cargo.read_text().replace('version = "0.1.0"', 'version = "0.1.1"'))

            self.assertEqual(sync.sync(root, None, check=True), [sync.CARGO_TOML])
            self.assertIn('version = "0.1.1"', cargo.read_text())
            self.assertEqual(sync.main(["--check", "--root", str(root)]), 1)

    def test_rejects_non_semver(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root)
            original = (root / sync.VERSION_BZL).read_text()
            for version in ("next", "01.8.3", "0.8.3-01", "0.8.3-rc..1"):
                with self.subTest(version=version):
                    with self.assertRaises(sync.VersionError):
                        sync.sync(root, version, check=False)
                    self.assertEqual((root / sync.VERSION_BZL).read_text(), original)

    def test_accepts_prerelease_and_build_metadata(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root)
            for version in ("0.8.3-0", "0.8.3-rc.1", "0.8.3-01a", "0.8.3-rc.1+build.01"):
                with self.subTest(version=version):
                    sync.sync(root, version, check=False)
                    self.assertEqual(sync.read_workspace_version((root / sync.VERSION_BZL).read_text()), version)

    def test_keeps_lockfile_changed_by_another_writer(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root)
            lock = root / sync.CARGO_LOCK
            updated = _LOCK.replace('checksum = "00"', 'checksum = "11"')
            sync_cargo_lock = sync.sync_cargo_lock

            def update_lock_after_read(*args) -> str:
                lock.write_text(updated, encoding="utf-8")
                return sync_cargo_lock(*args)

            with mock.patch.object(sync, "sync_cargo_lock", update_lock_after_read):
                with self.assertRaises(sync.VersionError):
                    sync.sync(root, "0.2.0", check=False)
            self.assertEqual(lock.read_text(), updated)

            sync.sync(root, None, check=False)
            self.assertIn('checksum = "11"', lock.read_text())
            self.assertEqual(sync.sync(root, None, check=True), [])

    def test_interrupted_write_keeps_the_original_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root)
            before = {path: path.read_text() for path in root.rglob("*") if path.is_file()}

            with mock.patch.object(Path, "replace", side_effect=KeyboardInterrupt):
                with self.assertRaises(KeyboardInterrupt):
                    sync.sync(root, "0.2.0", check=False)

            self.assertEqual({path: path.read_text() for path in root.rglob("*") if path.is_file()}, before)

    def test_rerun_completes_a_partial_bump(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root)
            replace = Path.replace
            calls = []

            def interrupt_second_replace(source: Path, target: Path) -> Path:
                calls.append(target)
                if len(calls) == 2:
                    raise KeyboardInterrupt
                return replace(source, target)

            with mock.patch.object(Path, "replace", interrupt_second_replace):
                with self.assertRaises(KeyboardInterrupt):
                    sync.sync(root, "0.2.0", check=False)
            self.assertNotEqual(sync.sync(root, None, check=True), [])

            sync.sync(root, None, check=False)

            self.assertEqual(sync.read_workspace_version((root / sync.VERSION_BZL).read_text()), "0.2.0")
            self.assertEqual(sync.sync(root, None, check=True), [])

    def test_repository_is_in_sync(self) -> None:
        if "VERSION_BZL" not in os.environ:
            self.skipTest("requires Bazel runfiles")
        runfiles = Runfiles.Create()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for env, path in (
                ("VERSION_BZL", sync.VERSION_BZL),
                ("CARGO_TOML", sync.CARGO_TOML),
                ("MODULE_BAZEL", sync.MODULE_BAZEL),
                ("CARGO_LOCK", sync.CARGO_LOCK),
                ("FUZZ_CARGO_LOCK", sync.FUZZ_CARGO_LOCK),
            ):
                (root / path).parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(runfiles.Rlocation(os.environ[env]), root / path)
            self.assertEqual(
                sync.sync(root, None, check=True),
                [],
                "run: bazel run //bazel/version:sync_workspace_version",
            )


if __name__ == "__main__":
    unittest.main()
