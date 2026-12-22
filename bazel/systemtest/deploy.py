"""One-shot deployment for a fresh Kind fixture, never a developer cluster."""

from __future__ import annotations

import json
import os
import subprocess
import time
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path

from releases import KIND, SCRIPTS, prepare


def shell(name: str, *args: str) -> None:
    subprocess.run(["bash", SCRIPTS / name, *args], check=True)


def kubectl(*args: str, payload: dict | None = None) -> None:
    subprocess.run(
        ["kubectl", "--context", "kind-" + os.environ["SPACE_KIND_CLUSTER"], *args],
        input=json.dumps(payload) if payload else None,
        text=True,
        check=True,
    )


def apply(objects: list[dict]) -> None:
    if not objects:
        raise ValueError("empty Kubernetes resource group")
    kubectl(
        "apply",
        "-f",
        "-",
        payload={"apiVersion": "v1", "kind": "List", "items": objects},
    )


def rollout(objects: list[dict]) -> None:
    """Start watches concurrently, including both roles of every node service."""

    def wait(obj: dict) -> None:
        meta = obj["metadata"]
        kubectl(
            "-n",
            meta["namespace"],
            "rollout",
            "status",
            obj["kind"].lower() + "/" + meta["name"],
            "--timeout=" + os.environ["SPACE_BOOTSTRAP_TIMEOUT"] + "s",
        )

    with ThreadPoolExecutor(max_workers=10) as pool:
        list(
            pool.map(
                wait,
                (
                    o
                    for o in objects
                    if o["kind"] in ("Deployment", "StatefulSet", "DaemonSet")
                ),
            )
        )


def job(name: str) -> None:
    """Watch the initial state and every subsequent transition, including failure."""
    command = [
        "kubectl",
        "--context",
        "kind-" + os.environ["SPACE_KIND_CLUSTER"],
        "-n",
        "space",
        "get",
        "job",
        name,
        "--watch",
        "--request-timeout=" + os.environ["SPACE_BOOTSTRAP_TIMEOUT"] + "s",
        "-o",
        # A new Job has no conditions yet. A go-template range over the absent
        # list prints nothing and keeps watching; a JSONPath filter ends it.
        'go-template={{range .status.conditions}}{{if eq .status "True"}}'
        '{{.type}}{{"\\n"}}{{end}}{{end}}',
    ]
    with subprocess.Popen(command, text=True, stdout=subprocess.PIPE) as proc:
        assert proc.stdout is not None
        try:
            for line in proc.stdout:
                if line.strip() == "Complete":
                    return
                if line.strip() in {"Failed", "FailureTarget"}:
                    kubectl("-n", "space", "describe", "job", name)
                    raise RuntimeError(f"Job {name} failed")
            raise RuntimeError(f"watch ended before Job {name} completed")
        finally:
            proc.terminate()


def initialize() -> None:
    cluster = os.environ["SPACE_KIND_CLUSTER"]
    shell("check-node-vendor.sh", cluster)
    # This stack owns a fresh cluster. Never mix credentials and staged seed
    # data with a previous stack, even if the coordinator process restarted.
    kubectl("create", "--save-config", "-f", str(KIND / "manifests/namespace.yaml"))
    for filename in ("runtimeclass", "priorityclasses"):
        kubectl("apply", "-f", str(KIND / "manifests" / (filename + ".yaml")))
    for pool, label in (
        ("infra", "space.pplx.net/infra"),
        ("sandbox", "node.kubernetes.io/space-enabled"),
    ):
        kubectl(
            "label",
            "nodes",
            "-l",
            "space.pplx.net/node-pool=" + pool,
            label + "=true",
            "--overwrite",
        )
    if os.environ["SPACE_KIND_SUBSTRATE"] == "direct":
        shell("register-direct-nodes.sh", "seed-ids")


def sandbox_key() -> None:
    ssh = Path(os.environ["SPACE_SANDBOX_SSH_DIR"])
    ssh.mkdir(parents=True, mode=0o700)
    key = ssh / "sandbox_ed25519"
    subprocess.run(
        [
            "ssh-keygen",
            "-q",
            "-t",
            "ed25519",
            "-N",
            "",
            "-C",
            "space-sandbox-local",
            "-f",
            key,
        ],
        check=True,
    )
    kubectl(
        "-n",
        "space",
        "create",
        "secret",
        "generic",
        "space-sandbox-ssh",
        "--from-file=" + str(key),
        "--from-file=" + str(key) + ".pub",
    )


def telemetry_settings() -> list[str]:
    config = json.loads(
        subprocess.check_output(
            ["python3", SCRIPTS / "datadog_backend.py", "preflight", "--for-deployment"]
        )
    )
    if config["backend"] != "off" or config["mode"] not in {"otel", "off"}:
        raise ValueError("the CI fixture supports only local OTel or telemetry off")
    return config["helm_set"]


def prepare_stack(scratch: Path, telemetry: list[str]) -> dict[str, list[dict]]:
    checksum = subprocess.check_output(
        ["bash", SCRIPTS / "sts-bridge-secret.sh"], text=True
    ).strip()
    if not checksum:
        raise ValueError("missing STS bridge secret checksum")
    return prepare(telemetry, checksum, scratch)


def stage_seed() -> None:
    sandbox_key()
    shell("build-seed.sh")
    shell("stage-seed-on-infra.sh")


def deploy(groups: dict[str, list[dict]], staged: Future[None]) -> None:
    """Split the API chart so its consumers cannot start ahead of migrations."""
    api = groups.pop("space-api-local")
    seed = groups.pop("space-seed-publish")
    serving = [o for o in api if o["kind"] in {"Deployment", "HorizontalPodAutoscaler"}]
    migration = [o for o in api if o not in serving]
    base = [
        obj
        for chart in (
            "space-sandbox-network-policy",
            "space-postgres",
            "space-redis-local",
            "space-object-store",
            "space-kind-sts-bridge",
            "space-kind-key-broker",
            "space-kind-fake-ec2",
            "space-metrics-server",
        )
        for obj in groups.pop(chart)
    ]
    # A fresh cluster has neither earlier releases nor a reconciler. Every
    # object is applied once and each Job is watched from its first state.
    apply(base)
    apply([obj for obj in migration if obj["kind"] != "Job"])
    apply([obj for obj in migration if obj["kind"] == "Job"])
    with ThreadPoolExecutor() as pool:
        infrastructure = pool.submit(rollout, base)
        bucket = pool.submit(job, "space-object-store-bucket-init")
        job("space-db-migrate")
        internal = groups.pop("space-internal-api-local")
        apply(internal)
        internal_ready = pool.submit(rollout, internal)

        def publish() -> None:
            staged.result()
            internal_ready.result()
            bucket.result()
            start = time.monotonic()
            apply(seed)
            job("space-seed-publish")
            print(
                f"[kind-stage] seed-publish seconds={time.monotonic() - start:.3f}",
                flush=True,
            )

        published = pool.submit(publish)
        infrastructure.result()
        apply(serving)
        rollout(serving)
        console = pool.submit(shell, "provision-local-console.sh")
        remaining = [obj for group in groups.values() for obj in group]
        apply(remaining)
        rollout(remaining)
        console.result()
        published.result()
    if os.environ["SPACE_KIND_SUBSTRATE"] == "direct":
        shell("register-direct-nodes.sh", "register")
    shell("wait-node-publication.sh", os.environ["SPACE_BOOTSTRAP_TIMEOUT"])


def verify() -> None:
    subprocess.run(["bash", "bazel/systemtest/verify-stack.sh"], check=True)
