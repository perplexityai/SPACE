"""One-shot deployment for a fresh Kind fixture, never a developer cluster."""

from __future__ import annotations

import json
import os
import subprocess
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path

from releases import KIND, SCRIPTS, image_uses, prepare, stage


def shell(name: str, *args: str) -> None:
    subprocess.run(["bash", SCRIPTS / name, *args], check=True)


def kubectl(*args: str, payload: dict | None = None) -> None:
    subprocess.run(
        ["kubectl", "--context", "kind-" + os.environ["SPACE_KIND_CLUSTER"], *args],
        input=json.dumps(payload) if payload else None,
        text=True,
        check=True,
    )


def apply(objects: list[dict], imports: dict[str, Future[str]]) -> None:
    if not objects:
        raise ValueError("empty Kubernetes resource group")
    # Only this batch writes its manifests. Imports share placement information
    # across releases but never mutate containers while we inspect them.
    for image, uses in image_uses(objects).items():
        ref = imports[image].result()
        for container, _ in uses:
            container["image"] = ref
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
        (
            'go-template={{range .status.conditions}}{{if eq .status "True"}}'
            '{{.type}}{{"\\n"}}{{end}}{{end}}'
        ),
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


def _keygen(key: Path, comment: str) -> None:
    subprocess.run(
        ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", comment, "-f", key],
        check=True,
    )


def sandbox_key() -> None:
    ssh = Path(os.environ["SPACE_SANDBOX_SSH_DIR"])
    ssh.mkdir(parents=True, mode=0o700)
    key = ssh / "sandbox_ed25519"
    _keygen(key, "space-sandbox-local")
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
    # The key the API signs sandbox SSH certificates with. Its public half is
    # a Secret of its own: a node can read every key of a Secret its pods use.
    # Both references are optional, so the Secrets must exist before the API
    # and the node services start.
    ca = ssh / "user_ca"
    _keygen(ca, "space-ssh-user-ca-local")
    for name, source in (
        ("space-ssh-user-ca", ca),
        ("space-ssh-user-ca-public", Path(str(ca) + ".pub")),
    ):
        kubectl(
            "-n",
            "space",
            "create",
            "secret",
            "generic",
            name,
            "--from-file=" + str(source),
        )
    # Signs the operators' break-glass certificates. The private half is here for
    # the smoke tests; a real cluster keeps it out of the cluster.
    operator_ca = ssh / "operator_ca"
    _keygen(operator_ca, "space-operator-ssh-ca-local")
    kubectl(
        "-n",
        "space",
        "create",
        "secret",
        "generic",
        "space-operator-ssh-ca",
        "--from-file=ca=" + str(operator_ca),
        "--from-file=ca.pub=" + str(operator_ca) + ".pub",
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


def prepare_stack(
    scratch: Path, telemetry: list[str], pool: ThreadPoolExecutor
) -> tuple[dict[str, list[dict]], dict[str, Future[str]]]:
    checksum = subprocess.check_output(
        ["bash", SCRIPTS / "sts-bridge-secret.sh"], text=True
    ).strip()
    if not checksum:
        raise ValueError("missing STS bridge secret checksum")
    return prepare(telemetry, checksum, scratch, pool)


def stage_seed(key: Future[None]) -> None:
    key.result()
    shell("build-seed.sh")
    shell("stage-seed-on-infra.sh")


def deploy(
    groups: dict[str, list[dict]],
    imports: dict[str, Future[str]],
    staged: Future[None],
) -> None:
    api = groups.pop("space-api-local")
    seed = groups.pop("space-seed-publish")
    internal = groups.pop("space-internal-api-local")
    serving = [o for o in api if o["kind"] in {"Deployment", "HorizontalPodAutoscaler"}]
    migration = [o for o in api if o["kind"] == "Job"]
    base = [
        obj
        for chart in (
            "space-sandbox-network-policy",
            "space-postgres",
            "space-redis-local",
            "space-object-store",
            "space-metrics-server",
        )
        for obj in groups.pop(chart)
    ]
    # Node releases can start without the APIs. Include their RBAC,
    # Services and admission policies in the same apply as their DaemonSets.
    nodes = []
    for chart, objects in list(groups.items()):
        if any(o["kind"] == "DaemonSet" for o in objects):
            nodes.extend(groups.pop(chart))

    def launch(name: str, objects: list[dict]) -> None:
        with stage(name):
            apply(objects, imports)
            rollout(objects)

    def base_ready() -> None:
        with stage("base-rollout"):
            rollout(base)

    with ThreadPoolExecutor(max_workers=10) as pool:
        # Start the mirror-backed services while the local imports run.
        with stage("base"):
            apply(base, imports)
        infrastructure = pool.submit(base_ready)
        bucket = pool.submit(job, "space-object-store-bucket-init")
        helpers = [
            pool.submit(launch, chart, groups.pop(chart))
            for chart in (
                "space-kind-sts-bridge",
                "space-kind-key-broker",
                "space-kind-fake-ec2",
            )
        ]
        # Includes the internal token Secret read by node-api.
        apply([o for o in api if o not in serving and o not in migration], imports)
        nodes_ready = pool.submit(launch, "node-charts", nodes)
        with stage("migrate"):
            apply(migration, imports)
            job("space-db-migrate")
        internal_ready = pool.submit(launch, "internal-api", internal)

        def publish() -> None:
            staged.result()
            internal_ready.result()
            bucket.result()
            # The serial bring-up had the base services and credential helpers
            # rolled out before the publisher started. Keep that order.
            infrastructure.result()
            for helper in helpers:
                helper.result()
            with stage("seed-publish"):
                apply(seed, imports)
                job("space-seed-publish")

        published = pool.submit(publish)
        infrastructure.result()
        for helper in helpers:
            helper.result()
        launch("serving-rollout", serving)
        console = pool.submit(shell, "provision-local-console.sh")
        # Keep Tilt's API readiness gates. Only the data plane needs both
        # APIs, and only the UI depends on provisioning the console.
        ui = groups.pop("space-ui-local", None)
        data_plane = groups.pop("space-data-plane-local")
        followers = {
            chart: pool.submit(launch, chart, objects)
            for chart, objects in groups.items()
        }
        internal_ready.result()
        followers["data-plane"] = pool.submit(launch, "data-plane", data_plane)
        console.result()
        if ui:
            followers["ui"] = pool.submit(launch, "ui", ui)
        nodes_ready.result()
        direct = os.environ["SPACE_KIND_SUBSTRATE"] == "direct"
        if not direct:
            # Kubernetes registration is the controller's responsibility.
            followers["space-cluster-controller-local"].result()
        with stage("node-publication"):
            if direct:
                shell("register-direct-nodes.sh", "register")
            shell("wait-node-publication.sh", os.environ["SPACE_BOOTSTRAP_TIMEOUT"])
        for follower in followers.values():
            follower.result()
        published.result()


def verify() -> None:
    with stage("verify"):
        subprocess.run(["bash", "bazel/systemtest/verify-stack.sh"], check=True)
