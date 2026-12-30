"""Exercise the deployment graph with real manifests and a recording API."""

import os
import subprocess
import unittest
from concurrent.futures import Future, ThreadPoolExecutor
from unittest.mock import patch

import deploy
from releases import image_uses, releases, render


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
    )
    def test_migration_gates_api_and_registration_follows_node_rollouts(self):
        plan = releases([], "b" * 16)
        groups = {}
        with ThreadPoolExecutor(max_workers=6) as pool:
            for release, objects in zip(plan, pool.map(render, plan), strict=True):
                groups.setdefault(release.chart, []).extend(objects)
        imports = {}
        for image in image_uses([obj for group in groups.values() for obj in group]):
            imports[image] = Future()
            imports[image].set_result(image + ":loaded")
        staged = Future()
        staged.set_result(None)
        events = []

        def kubectl(*args, payload=None):
            if payload:
                for item in payload["items"]:
                    events.append(("apply", item["kind"], item["metadata"]["name"]))
            else:
                events.append(("ready", args[4]))

        with (
            patch.object(deploy, "kubectl", kubectl),
            patch.object(deploy, "job", lambda name: events.append(("complete", name))),
            patch.object(deploy, "shell", lambda *args: events.append(args)),
        ):
            deploy.deploy(groups, imports, staged)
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
