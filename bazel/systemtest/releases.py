"""Render the Kind fixtures from packaged charts and load only the required images."""

from __future__ import annotations

import json
import os
import subprocess
import time
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import yaml

KIND = Path("infra/space/kind")
SCRIPTS = KIND / "scripts"

RUST_IMAGES = {
    "space-api",
    "space-cluster-controller",
    "space-data-plane",
    "space-kind-key-broker",
    "space-worker",
}


@dataclass(frozen=True)
class Release:
    chart: str
    values: tuple[str, ...] = ()
    name: str = "space"
    namespace: str = "space"


def releases(telemetry: list[str], checksum: str) -> list[Release]:
    """Keep the release names stable: templates use them for resource names."""
    substrate = os.environ["SPACE_KIND_SUBSTRATE"]
    rust = ("rustBuild=" + os.environ["SPACE_KIND_RUST_BUILD"],)
    common = (
        *telemetry,
        "storageCredentials=" + os.environ["SPACE_KIND_STORAGE_CREDENTIALS"],
        "storageExchange.secretChecksum=" + checksum,
        *rust,
    )
    api = [*common, "substrate=" + substrate]
    if surge := os.getenv("SPACE_KIND_API_MAX_SURGE"):
        api.append("rollingUpdate.maxSurge=" + surge)
    result = [
        Release("space-sandbox-network-policy"),
        Release("space-postgres", common),
        Release("space-redis-local", common),
        Release("space-object-store", (*common, "service.nodePort=30083")),
        Release("space-kind-sts-bridge", common),
        Release("space-kind-key-broker", rust),
        Release("space-kind-fake-ec2", common),
        Release("space-metrics-server", namespace="kube-system"),
        Release("space-api-local", tuple(api)),
        Release("space-internal-api-local", (*telemetry, *rust)),
        Release("space-credmgr-authority-local", common),
        Release("space-data-plane-local", common),
        Release("space-cluster-controller-local", (*common, "substrate=" + substrate)),
        Release("space-node-debug", rust),
        Release("space-seed-publish", (*common, "seedHostPath=/var/lib/space-seed")),
    ]
    if os.getenv("SPACE_KIND_SKIP_UI") != "1":
        result.append(
            Release(
                "space-ui-local",
                (*common, "service.type=NodePort", "service.nodePort=30030"),
            )
        )
    nodes = subprocess.check_output(
        ["bash", KIND / "lib/node-services.sh", "releases"], text=True
    )
    for line in nodes.splitlines():
        name, role, service = line.split()
        values = [*common, "node.role=" + role, "node.substrate=" + substrate]
        if service == "node-ctl" and (
            poll := os.getenv("SPACE_KIND_NODECTL_POLL_INTERVAL_SECS")
        ):
            values.append("pollIntervalSecs=" + poll)
        result.append(Release(f"space-{service}-local", tuple(values), name))
    return result


def render(release: Release) -> list[dict]:
    archive = Path("kind-charts") / f"{release.chart}.tgz"
    argv = [
        "helm",
        "template",
        release.name,
        str(archive),
        "--namespace",
        release.namespace,
    ]
    overlays = ["kind"]
    if release.name == "space-builder":
        overlays.append("builder")
    for overlay in overlays:
        path = KIND / "charts" / release.chart / f"values-{overlay}.yaml"
        if path.is_file():
            argv.extend(["-f", str(path)])
    for value in release.values:
        argv.extend(["--set", value])
    rendered = subprocess.check_output(argv, text=True)
    return [doc for doc in yaml.safe_load_all(rendered) if doc]


def image_uses(objects: list[dict]) -> dict[str, list[tuple[dict, dict]]]:
    """Collect every placement before importing a shared image, e.g. space-worker."""
    uses: dict[str, list[tuple[dict, dict]]] = {}
    for obj in objects:
        spec = obj.get("spec", {})
        if obj["kind"] == "CronJob":
            spec = spec["jobTemplate"]["spec"]
        if obj["kind"] != "Pod":
            spec = spec.get("template", {}).get("spec", {})
        affinity = spec.get("affinity", {}).get("nodeAffinity", {})
        required = affinity.get("requiredDuringSchedulingIgnoredDuringExecution", {})
        placement = {
            "nodeSelector": spec.get("nodeSelector", {}),
            "nodeSelectorTerms": required.get("nodeSelectorTerms", []),
            "nodeName": spec.get("nodeName", ""),
        }
        for key in ("containers", "initContainers", "ephemeralContainers"):
            for container in spec.get(key, []):
                image = container["image"]
                if image.endswith(":local"):
                    uses.setdefault(image.removesuffix(":local"), []).append(
                        (container, placement)
                    )
    return uses


@contextmanager
def stage(name: str):
    started = time.time()
    start = time.monotonic()
    try:
        yield
    finally:
        elapsed = time.monotonic() - start
        print(
            f"[kind-stage] {name} seconds={elapsed:.3f} start={started:.3f}", flush=True
        )


def load_image(image: str, uses: list[tuple[dict, dict]], scratch: Path) -> str:
    """Validate build labels, then stream the verified archive into containerd."""
    manifest = os.environ["SPACE_KIND_PREBUILT_TARBALLS_MANIFEST"]
    common = ["--cluster", os.environ["SPACE_KIND_CLUSTER"], "--image", image]
    rust = (
        ["--rust-build", os.environ["SPACE_KIND_RUST_BUILD"]]
        if image in RUST_IMAGES
        else []
    )
    subprocess.run(
        [
            "python3",
            SCRIPTS / "image-provenance.py",
            "import-tarball",
            *common,
            "--manifest",
            manifest,
            *rust,
        ],
        check=True,
    )
    placements: list[dict] = []
    for _, placement in uses:
        if placement not in placements:
            placements.append(placement)
    ref = scratch / image
    subprocess.run(
        [
            "python3",
            SCRIPTS / "kind-load-image.py",
            *common,
            "--tarball-manifest",
            manifest,
            "--ref-file",
            ref,
        ],
        env={**os.environ, "SPACE_KIND_IMAGE_PLACEMENT": json.dumps(placements)},
        check=True,
    )
    resolved = ref.read_text().strip()
    if not resolved.startswith(image + ":") or resolved.endswith(":local"):
        raise ValueError(f"unexpected loaded image reference for {image}: {resolved}")
    return resolved


def prepare(
    telemetry: list[str], checksum: str, scratch: Path, pool: ThreadPoolExecutor
) -> tuple[dict[str, list[dict]], dict[str, Future[str]]]:
    plan = releases(telemetry, checksum)
    rendered = list(pool.map(render, plan))
    uses = image_uses([obj for group in rendered for obj in group])
    manifest = json.loads(
        Path(os.environ["SPACE_KIND_PREBUILT_TARBALLS_MANIFEST"]).read_text()
    )
    expected = set(manifest)
    if os.getenv("SPACE_KIND_SKIP_UI") == "1":
        expected.discard("space-ui")
    if set(uses) != expected:
        raise ValueError(f"chart/archive mismatch: {set(uses) ^ expected}")

    def load(image: str) -> str:
        with stage("image-load-" + image):
            return load_image(image, uses[image], scratch)

    imports = {image: pool.submit(load, image) for image in uses}
    groups: dict[str, list[dict]] = {}
    for release, objects in zip(plan, rendered, strict=True):
        groups.setdefault(release.chart, []).extend(objects)
    return groups, imports
