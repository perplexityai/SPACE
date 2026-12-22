"""Exercise the deployment graph with real manifests and a recording API."""

import json
import os
import subprocess
import unittest
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from unittest.mock import patch

import deploy
from releases import RUST_IMAGES, image_uses, prepare


class DeploymentTest(unittest.TestCase):
    @patch.dict(
        os.environ,
        PYTHONSAFEPATH="1",
        PYTHONPATH="",
        SPACE_KIND_CLUSTER="space-local",
        SPACE_KIND_OBSERVABILITY_LAYOUT="ci",
    )
    def test_safe_path_preflight_and_observability_guard(self):
        for mode in ("off", "otel"):
            with (
                self.subTest(mode=mode),
                patch.dict(os.environ, SPACE_KIND_TELEMETRY_MODE=mode),
            ):
                self.assertIn(
                    "telemetry.cluster=space-local", deploy.telemetry_settings()
                )
                subprocess.run(
                    ["python3", deploy.SCRIPTS / "datadog_backend.py", "guard-owner"],
                    check=True,
                )

    @patch.dict(os.environ, SPACE_KIND_CLUSTER="space-local")
    def test_existing_namespace_stops_initialization(self):
        with patch("deploy.shell"), patch("deploy.kubectl") as client:
            client.side_effect = subprocess.CalledProcessError(1, "kubectl")
            with self.assertRaises(subprocess.CalledProcessError):
                deploy.initialize()
            client.assert_called_once_with(
                "create",
                "--save-config",
                "-f",
                "infra/space/kind/manifests/namespace.yaml",
            )

    @patch.dict(
        os.environ,
        SPACE_KIND_SUBSTRATE="direct",
        SPACE_KIND_RUST_BUILD="release",
        SPACE_KIND_STORAGE_CREDENTIALS="static",
        SPACE_BOOTSTRAP_TIMEOUT="1200",
        SPACE_KIND_SKIP_UI="0",
    )
    def test_migration_gates_api_and_registration_follows_node_rollouts(self):
        staged = Future()
        staged.set_result(None)
        events = []
        postgres_started = Event()
        migration_started = Event()
        nodes_started = Event()

        def load(image, uses, scratch):
            if image == "space-api":
                self.assertTrue(postgres_started.wait(5))
            if image == "space-worker":
                self.assertTrue(migration_started.wait(5))
            return image + ":loaded"

        def job(name):
            if name == "space-db-migrate":
                # The worker import overlaps migration. Nodes must not wait
                # for the serving API (or even the end of migration).
                migration_started.set()
                self.assertTrue(nodes_started.wait(5))
            events.append(("complete", name))

        def kubectl(*args, payload=None):
            if payload:
                self.assertFalse(image_uses(payload["items"]))
                for item in payload["items"]:
                    events.append(("apply", item["kind"], item["metadata"]["name"]))
                    if item["kind"] == "StatefulSet":
                        postgres_started.set()
                    if item["kind"] == "DaemonSet":
                        nodes_started.set()
            else:
                events.append(("ready", args[4]))

        with (
            TemporaryDirectory() as tmp,
            patch.dict(
                os.environ, SPACE_KIND_PREBUILT_TARBALLS_MANIFEST=tmp + "/images"
            ),
            patch("releases.load_image", load),
            patch.object(deploy, "kubectl", kubectl),
            patch.object(deploy, "job", job),
            patch.object(deploy, "shell", lambda *args: events.append(args)),
            ThreadPoolExecutor(max_workers=8) as pool,
        ):
            images = RUST_IMAGES | {
                "space-ui",
                "space-kind-sts-bridge",
                "space-kind-fake-ec2",
                "space-seed-publish",
            }
            (Path(tmp) / "images").write_text(json.dumps(dict.fromkeys(images)))
            groups, imports = prepare([], "b" * 16, Path(tmp), pool)
            deploy.deploy(groups, imports, staged)
        for service in (
            "space-cluster-controller",
            "space-credmgr-authority",
            "space-data-plane",
        ):
            self.assertLess(
                events.index(("ready", "deployment/space-api")),
                events.index(("apply", "Deployment", service)),
            )
        self.assertLess(
            events.index(("ready", "deployment/space-internal-api")),
            events.index(("apply", "Deployment", "space-data-plane")),
        )
        self.assertLess(
            events.index(("provision-local-console.sh",)),
            events.index(("apply", "Deployment", "space-ui")),
        )
        for gate in (
            ("ready", "deployment/space-internal-api"),
            ("complete", "space-object-store-bucket-init"),
        ):
            self.assertLess(
                events.index(gate), events.index(("apply", "Job", "space-seed-publish"))
            )
        self.assertIn(("complete", "space-seed-publish"), events)
        self.assertLess(
            events.index(("apply", "Job", "space-db-migrate")),
            events.index(("complete", "space-db-migrate")),
        )
        self.assertLess(
            events.index(("complete", "space-db-migrate")),
            events.index(("apply", "Deployment", "space-api")),
        )
        for service in ("space-node-api", "space-builder-node-api"):
            self.assertLess(
                events.index(("ready", "daemonset/" + service)),
                events.index(("register-direct-nodes.sh", "register")),
            )
        self.assertLess(
            events.index(("register-direct-nodes.sh", "register")),
            events.index(("wait-node-publication.sh", "1200")),
        )

    @patch.dict(os.environ, SPACE_KIND_CLUSTER="test", SPACE_BOOTSTRAP_TIMEOUT="1200")
    def test_job_watch_does_not_accept_a_failed_job_or_eof(self):
        with patch("deploy.subprocess.Popen") as child, patch("deploy.kubectl"):
            proc = child.return_value.__enter__.return_value
            for output in (["Failed"], [], ["FailureTarget"]):
                proc.stdout = output
                with self.assertRaises(RuntimeError):
                    deploy.job("migration")
            proc.stdout = ["SuccessCriteriaMet", "Complete"]
            deploy.job("migration")
        command = child.call_args.args[0]
        self.assertIn("--request-timeout=1200s", command)
        # Parse the actual JSONPath offline: a literal LF inside quotes is
        # invalid even though the mocked watch can still return a line.
        subprocess.run(
            [
                "kubectl",
                "config",
                "view",
                "--kubeconfig=/dev/null",
                "-o",
                command[command.index("-o") + 1],
            ],
            check=True,
        )
