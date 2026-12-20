"""Coverage, runtime isolation and failure checks without a container daemon."""

import hashlib
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import image_exec_test as check


class ExecTest(unittest.TestCase):
    def test_placements(self):
        def image(*paths):
            return {
                "files": {
                    path: {
                        "type": "file",
                        "elf": {"interpreter": "/loader"},
                        "mode": "0755",
                    }
                    for path in paths
                }
            }

        inventories = {
            "worker": image(
                "/opt/space/data/spaced/spaced",
                "/opt/space/data/spaced/spaced-svc",
                *(f"/bin/{i}" for i in range(26)),
            ),
            "builder": image("/bundle/a", "/bundle/b", "/bundle/c"),
        }
        rules = check.parity.elf_rules(
            {"elf_scopes": [{"image": list(inventories), "path": "/**"}]},
            set(inventories),
        )
        plan = check.placements(rules, inventories)
        self.assertEqual(plan["worker", "/opt/space/data/spaced/spaced"], "seed")
        self.assertEqual(plan["worker", "/bin/0"], "worker")
        self.assertEqual(plan["builder", "/bundle/a"], "blocked")
        files = inventories["worker"]["files"]
        files["/bin/0"]["mode"] = "0644"
        with self.assertRaisesRegex(ValueError, "executable"):
            check.placements(rules, inventories)
        del files["/bin/0"]
        with self.assertRaisesRegex(ValueError, "coverage"):
            check.placements(rules, inventories)

    def test_seed_must_match_worker_bytes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            binary = root / "usr/local/bin/spaced"
            binary.parent.mkdir(parents=True)
            binary.write_bytes(b"seed")
            expected = "sha256:" + hashlib.sha256(b"seed").hexdigest()
            path = "/opt/space/data/spaced/spaced"
            self.assertEqual(
                check.seed_path(root, path, expected), "/usr/local/bin/spaced"
            )
            binary.write_bytes(b"different")
            with self.assertRaisesRegex(ValueError, "differs"):
                check.seed_path(root, path, expected)

    @patch("image_exec_test.subprocess.run")
    def test_runtime(self, run):
        run.return_value = subprocess.CompletedProcess([], 0, "Usage: tool --help")
        check.probe("id", "/tool", {})
        command = run.call_args.args[0]
        for option in (
            "--network=none",
            "--read-only",
            "--pull=never",
            "--env=LD_BIND_NOW=1",
        ):
            self.assertIn(option, command)
        self.assertEqual(command[-2:], ["id", "--help"])
        self.assertFalse(any(arg.startswith(("--user", "--volume")) for arg in command))
        check.probe("/seed", "/tool", {}, seed=True)
        self.assertEqual(run.call_args.args[0][-3:], ["--rootfs", "/seed", "--help"])
        for rc, output in [(0, ""), (127, "missing library"), (1, "Usage: tool")]:
            run.return_value = subprocess.CompletedProcess([], rc, output)
            with self.assertRaises(RuntimeError):
                check.probe("id", "/tool", {})
        run.side_effect = subprocess.TimeoutExpired("podman", 45)
        with self.assertRaises(subprocess.TimeoutExpired):
            check.probe("id", "/tool", {})
