"""Render the real archives for each substrate; no cluster or registry required."""

import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

from releases import RUST_IMAGES, image_uses, releases, render


class ChartTest(unittest.TestCase):
    def test_render(self):
        for substrate in ("kubernetes", "direct"):
            with (
                self.subTest(substrate=substrate),
                patch.dict(
                    os.environ,
                    SPACE_KIND_SUBSTRATE=substrate,
                    SPACE_KIND_RUST_BUILD="test-hooks",
                    SPACE_KIND_STORAGE_CREDENTIALS="static"
                    if substrate == "direct"
                    else "exchange",
                    SPACE_KIND_NODECTL_POLL_INTERVAL_SECS="5",
                    SPACE_KIND_API_MAX_SURGE="100%",
                    SPACE_KIND_SKIP_UI="0",
                ),
            ):
                plan = releases([], "a" * 64)
                with ThreadPoolExecutor(max_workers=6) as pool:
                    objects = [obj for group in pool.map(render, plan) for obj in group]
                uses = image_uses(objects)
                self.assertEqual(
                    set(uses),
                    RUST_IMAGES
                    | {
                        "space-ui",
                        "space-kind-sts-bridge",
                        "space-kind-fake-ec2",
                        "space-seed-publish",
                    },
                )
                workloads = {(obj["kind"], obj["metadata"]["name"]) for obj in objects}
                self.assertIn(("DaemonSet", "space-builder-build-manager"), workloads)
                self.assertIn(("DaemonSet", "space-node-api"), workloads)
                self.assertIn(("Job", "space-seed-publish"), workloads)
                self.assertIn(("Job", "space-db-migrate"), workloads)
                self.assertEqual(sum(kind == "DaemonSet" for kind, _ in workloads), 18)
