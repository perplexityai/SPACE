#!/usr/bin/env python3
"""Verify the Kind shared Rust artifacts OCI image layout."""

from __future__ import annotations

import argparse
import json
import sys
import tarfile
from pathlib import Path

from python.runfiles import Runfiles


def _resolve_runfile(raw: str) -> Path:
    direct = Path(raw)
    if direct.exists():
        return direct
    rf = Runfiles.Create()
    if rf is not None:
        resolved = rf.Rlocation(raw)
        if resolved:
            path = Path(resolved)
            if path.exists():
                return path
    raise FileNotFoundError(f"unable to resolve runfile {raw!r}")

EXPECTED_KIND_BINS = [
    "/artifacts/bin/grpc_health_probe",
    "/artifacts/bin/space-api-svc",
    "/artifacts/bin/space-buildmgr",
    "/artifacts/bin/space-buildmgr-svc",
    "/artifacts/bin/space-cluster-controller",
    "/artifacts/bin/space-credmgr-svc",
    "/artifacts/bin/space-data-plane-svc",
    "/artifacts/bin/space-db-migrator",
    "/artifacts/bin/space-internal-api-svc",
    "/artifacts/bin/space-mock-branching-key-provider-svc",
    "/artifacts/bin/space-netgtw-svc",
    "/artifacts/bin/space-node-api-svc",
    "/artifacts/bin/space-nodectl",
    "/artifacts/bin/space-nodectl-svc",
    "/artifacts/bin/space-nodemgr-svc",
    "/artifacts/bin/space-rtmgr",
    "/artifacts/bin/space-rtmgr-svc",
    "/artifacts/bin/space-runtime-supervisor-svc",
    "/artifacts/bin/space-sbxmgr",
    "/artifacts/bin/space-sbxmgr-svc",
    "/artifacts/bin/space-spaced-host-svc",
    "/artifacts/bin/space-template-publish",
    "/artifacts/bin/space-tmplmgr",
    "/artifacts/bin/space-tmplmgr-svc",
    "/artifacts/bin/space-volmgr",
    "/artifacts/bin/space-volmgr-svc",
    "/artifacts/bin/spaced",
    "/artifacts/bin/spaced-svc",
    "/artifacts/etc/space-runtime-supervisor-compatibility",
]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--image", required=True)
    parser.add_argument("--arch", required=True, choices=["amd64", "arm64"])
    parser.add_argument("--rust-build", required=True, choices=["release", "test-hooks"])
    args = parser.parse_args()

    image_dir = _resolve_runfile(args.image)
    index = json.loads((image_dir / "index.json").read_text(encoding="utf-8"))
    manifest_digest = index["manifests"][0]["digest"].split(":", 1)[1]
    manifest = json.loads(
        (image_dir / "blobs" / "sha256" / manifest_digest).read_text(encoding="utf-8")
    )
    config_digest = manifest["config"]["digest"].split(":", 1)[1]
    config = json.loads(
        (image_dir / "blobs" / "sha256" / config_digest).read_text(encoding="utf-8")
    )

    if config.get("os") != "linux" or config.get("architecture") != args.arch:
        raise AssertionError(
            f"expected linux/{args.arch}, got {config.get('os')}/{config.get('architecture')}"
        )
    labels = (config.get("config") or {}).get("Labels") or {}
    if labels.get("org.opencontainers.image.title") != "space-rust-build-kind":
        raise AssertionError(f"unexpected title label: {labels!r}")
    if labels.get("space.pplx.net/kind-rust-build") != args.rust_build:
        raise AssertionError(
            f"expected space.pplx.net/kind-rust-build={args.rust_build!r}, got labels: {labels!r}"
        )

    paths: set[str] = set()
    for layer in manifest.get("layers", []):
        layer_path = image_dir / "blobs" / "sha256" / layer["digest"].split(":", 1)[1]
        mode = "r:gz" if layer_path.read_bytes()[:2] == b"\x1f\x8b" else "r:"
        with tarfile.open(layer_path, mode) as tf:
            for member in tf.getmembers():
                paths.add("/" + member.name.lstrip("./"))

    missing = [p for p in EXPECTED_KIND_BINS if p not in paths]
    if missing:
        raise AssertionError(f"missing expected Kind artifact binaries: {missing}")

    print(f"Verified space-rust-build-kind OCI image with all {len(EXPECTED_KIND_BINS)} binaries.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
