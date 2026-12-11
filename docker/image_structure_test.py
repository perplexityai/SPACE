#!/usr/bin/env python3
"""Verify OCI image layouts and deployable containerd shim artifacts."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import struct
import sys
import tarfile
from pathlib import Path


def _verify_static_linux_amd64_elf(binary_path: Path, sha256_path: Path) -> None:
    data = binary_path.read_bytes()
    if len(data) < 64 or data[:4] != b"\x7fELF":
        raise AssertionError(f"{binary_path}: not an ELF binary")
    ei_class = data[4]
    ei_data = data[5]
    if ei_class != 2 or ei_data != 1:
        raise AssertionError(
            f"{binary_path}: expected 64-bit little-endian ELF, got class={ei_class} data={ei_data}"
        )
    e_machine, _e_version, _e_entry, e_phoff, _e_shoff, _e_flags, _e_ehsize, e_phentsize, e_phnum = (
        struct.unpack_from("<HIQQQIHHH", data, 18)
    )
    if e_machine != 62:
        raise AssertionError(f"{binary_path}: expected EM_X86_64 (62), got {e_machine}")
    for i in range(e_phnum):
        off = e_phoff + i * e_phentsize
        p_type = struct.unpack_from("<I", data, off)[0]
        if p_type == 3:  # PT_INTERP
            raise AssertionError(f"{binary_path}: expected static binary, found PT_INTERP")

    actual_sha = hashlib.sha256(data).hexdigest()
    recorded = sha256_path.read_text(encoding="utf-8").strip()
    expected_line = f"{actual_sha}  containerd-shim-space-v2"
    if recorded != expected_line:
        raise AssertionError(
            f"{sha256_path}: sha256 mismatch: expected {expected_line!r}, got {recorded!r}"
        )


def _load_oci_image(layout_dir: Path) -> tuple[dict, list[Path]]:
    index_path = layout_dir / "index.json"
    if not index_path.is_file():
        raise AssertionError(f"{layout_dir}: missing index.json")
    index = json.loads(index_path.read_text(encoding="utf-8"))
    manifests = index.get("manifests", [])
    if not manifests:
        raise AssertionError(f"{layout_dir}: index.json has no manifests")
    manifest_digest = manifests[0]["digest"].split(":", 1)[1]
    manifest = json.loads(
        (layout_dir / "blobs" / "sha256" / manifest_digest).read_text(encoding="utf-8")
    )
    config_digest = manifest["config"]["digest"].split(":", 1)[1]
    config = json.loads(
        (layout_dir / "blobs" / "sha256" / config_digest).read_text(encoding="utf-8")
    )
    layer_paths = [
        layout_dir / "blobs" / "sha256" / layer["digest"].split(":", 1)[1]
        for layer in manifest.get("layers", [])
    ]
    return config, layer_paths


def _collect_layer_paths(layer_paths: list[Path]) -> set[str]:
    paths: set[str] = set()
    abs_symlinks: list[tuple[str, str]] = []
    for layer_path in layer_paths:
        raw = layer_path.read_bytes()
        mode = "r:gz" if raw[:2] == b"\x1f\x8b" else "r:"
        with tarfile.open(layer_path, mode) as tf:
            for member in tf.getmembers():
                norm = "/" + member.name.lstrip("./")
                paths.add(norm)
                if mode == "r:" and member.issym() and os.path.isabs(member.linkname):
                    abs_symlinks.append((norm, member.linkname))
    virtual_prefixes = ("/proc/", "/dev/", "/sys/", "/run/")
    dangling = [
        (src, dst)
        for src, dst in abs_symlinks
        if dst not in paths
        and not dst.startswith(virtual_prefixes)
        and dst not in ("/proc", "/dev", "/sys", "/run")
    ]
    if dangling:
        sample = ", ".join(f"{src} -> {dst}" for src, dst in dangling[:5])
        raise AssertionError(
            f"OCI layers contain {len(dangling)} dangling absolute symlink(s): {sample}"
        )
    return paths


def _read_layer_file(layer_paths: list[Path], target_path: str) -> bytes | None:
    content: bytes | None = None
    for layer_path in layer_paths:
        raw = layer_path.read_bytes()
        mode = "r:gz" if raw[:2] == b"\x1f\x8b" else "r:"
        with tarfile.open(layer_path, mode) as tf:
            for member in tf.getmembers():
                norm = "/" + member.name.lstrip("./")
                if norm == target_path and member.isfile():
                    extracted = tf.extractfile(member)
                    if extracted is not None:
                        content = extracted.read()
    return content


def _check_image(
    name: str,
    layout_dir: Path,
    *,
    expected_title: str,
    expected_arch: str = "amd64",
    expected_workdir: str | None = None,
    expected_ports: list[str] | None = None,
    expected_user: str | None = None,
    expected_entrypoint: list[str] | None = None,
    expected_env_substrings: list[str] | None = None,
    revision_sha_path: str | None = None,
    required_paths: list[str],
) -> tuple[dict, set[str], list[Path]]:
    config, layer_paths = _load_oci_image(layout_dir)
    if config.get("architecture") != expected_arch or config.get("os") != "linux":
        raise AssertionError(
            f"{name}: expected linux/{expected_arch}, got {config.get('os')}/{config.get('architecture')}"
        )
    img_cfg = config.get("config", {})
    labels = img_cfg.get("Labels") or {}
    if labels.get("org.opencontainers.image.title") != expected_title:
        raise AssertionError(
            f"{name}: expected title {expected_title!r}, got {labels.get('org.opencontainers.image.title')!r}"
        )
    if not labels.get("org.opencontainers.image.description"):
        raise AssertionError(f"{name}: missing org.opencontainers.image.description label")
    if expected_workdir is not None and img_cfg.get("WorkingDir") != expected_workdir:
        raise AssertionError(
            f"{name}: expected WorkingDir {expected_workdir!r}, got {img_cfg.get('WorkingDir')!r}"
        )
    if expected_ports:
        exposed = set((img_cfg.get("ExposedPorts") or {}).keys())
        for port in expected_ports:
            if port not in exposed:
                raise AssertionError(f"{name}: missing exposed port {port!r} in {exposed}")
    if expected_user is not None and img_cfg.get("User") != expected_user:
        raise AssertionError(
            f"{name}: expected User {expected_user!r}, got {img_cfg.get('User')!r}"
        )
    if expected_entrypoint is not None and img_cfg.get("Entrypoint") != expected_entrypoint:
        raise AssertionError(
            f"{name}: expected Entrypoint {expected_entrypoint!r}, got {img_cfg.get('Entrypoint')!r}"
        )
    if expected_env_substrings:
        env_list = img_cfg.get("Env") or []
        for needle in expected_env_substrings:
            if not any(needle in entry for entry in env_list):
                raise AssertionError(f"{name}: missing env entry containing {needle!r} in {env_list}")

    all_paths = _collect_layer_paths(layer_paths)
    missing = [p for p in required_paths if p not in all_paths]
    if missing:
        raise AssertionError(f"{name}: missing expected paths in image layers: {missing}")

    if revision_sha_path is not None:
        raw_sha = _read_layer_file(layer_paths, revision_sha_path)
        if raw_sha is None:
            raise AssertionError(f"{name}: missing {revision_sha_path}")
        expected_rev = raw_sha.decode("utf-8").strip()
        actual_rev = labels.get("org.opencontainers.image.revision")
        if actual_rev != expected_rev:
            raise AssertionError(
                f"{name}: org.opencontainers.image.revision ({actual_rev!r}) "
                f"does not match {revision_sha_path} ({expected_rev!r})"
            )

    return labels, all_paths, layer_paths


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--shim-bin", required=True, type=Path)
    parser.add_argument("--shim-sha256", required=True, type=Path)
    parser.add_argument("--api-image", required=True, type=Path)
    parser.add_argument("--data-plane-image", required=True, type=Path)
    parser.add_argument("--cluster-controller-image", required=True, type=Path)
    parser.add_argument("--builder-bundle-image", required=True, type=Path)
    parser.add_argument("--builder-bundle-arch", default="amd64")
    parser.add_argument("--worker-image", required=True, type=Path)
    parser.add_argument("--rollout-mng-image", required=True, type=Path)
    args = parser.parse_args()

    _verify_static_linux_amd64_elf(args.shim_bin, args.shim_sha256)

    _check_image(
        "api_image",
        args.api_image,
        expected_title="space-api",
        expected_workdir="/space",
        expected_ports=["8080/tcp"],
        expected_user="952:952",
        expected_env_substrings=["PATH=/space/smoke/venv/bin:"],
        revision_sha_path="/etc/space/build-git-sha",
        required_paths=[
            "/space/bin/space-api-svc",
            "/space/bin/space-db-migrator",
            "/space/bin/space-template-publish",
            "/space/bin/space-db-migrate.sh",
            "/space/bin/space-db-bootstrap-roles.sh",
            "/space/bin/space-db-provision.sh",
            "/space/smoke/venv/bin/python3",
            "/usr/local/bin/python3",
            "/space/smoke/venv/lib/python3.11/site-packages/e2b/__init__.py",
            "/space/smoke/venv/lib/python3.11/site-packages/e2b_code_interpreter/__init__.py",
            "/space/smoke/venv/lib/python3.11/site-packages/requests/__init__.py",
            "/space/smoke/suites/pyproject.toml",
            "/space/smoke/suites/scripts/space-cluster-smoke.py",
            "/etc/ssl/certs/ca-certificates.crt",
            "/etc/space/build-git-sha",
        ],
    )
    _check_image(
        "data_plane_image",
        args.data_plane_image,
        expected_title="space-data-plane",
        expected_workdir="/space",
        expected_ports=["8090/tcp"],
        expected_user="954:954",
        revision_sha_path="/etc/space/build-git-sha",
        required_paths=[
            "/space/bin/space-data-plane-svc",
            "/etc/ssl/certs/ca-certificates.crt",
            "/etc/space/build-git-sha",
        ],
    )
    _check_image(
        "cluster_controller_image",
        args.cluster_controller_image,
        expected_title="space-cluster-controller",
        expected_workdir="/space",
        expected_user="953:953",
        revision_sha_path="/etc/space/build-git-sha",
        required_paths=[
            "/space/bin/space-cluster-controller",
            "/etc/space/build-git-sha",
            "/etc/ssl/certs/ca-certificates.crt",
        ],
    )
    _check_image(
        "builder_bundle_image",
        args.builder_bundle_image,
        expected_title="space-buildmgr-bundle",
        expected_arch=args.builder_bundle_arch,
        revision_sha_path="/bundle/space/etc/build-git-sha",
        required_paths=[
            "/bundle/space/bin/space-buildmgr",
            "/bundle/space/bin/space-tmplmgr",
            "/bundle/space/bin/space-db-migrator",
            "/bundle/space/etc/build-git-sha",
        ],
    )
    worker_labels, worker_paths, _ = _check_image(
        "worker_image",
        args.worker_image,
        expected_title="space-worker",
        expected_env_substrings=["PATH=/opt/space/bin:"],
        revision_sha_path="/etc/space/build-git-sha",
        required_paths=[
            "/opt/space/bin/grpc_health_probe",
            "/opt/space/bin/space-runtime-supervisor-svc",
            "/opt/space/bin/space-rtmgr-svc",
            "/opt/space/bin/space-rtmgr",
            "/opt/space/bin/space-nodemgr-svc",
            "/opt/space/bin/space-sbxmgr",
            "/opt/space/bin/space-nodectl",
            "/opt/space/bin/space-sbxmgr-svc",
            "/opt/space/bin/space-spaced-host-svc",
            "/opt/space/bin/space-netgtw-svc",
            "/opt/space/bin/space-tmplmgr-svc",
            "/opt/space/bin/space-volmgr",
            "/opt/space/bin/space-credmgr-svc",
            "/opt/space/bin/space-volmgr-svc",
            "/opt/space/bin/space-nodectl-svc",
            "/opt/space/bin/space-node-api-svc",
            "/opt/space/bin/space-internal-api-svc",
            "/opt/space/bin/space-buildmgr",
            "/opt/space/bin/space-buildmgr-svc",
            "/opt/space/bin/space-tmplmgr",
            "/opt/space/bin/space-db-migrator",
            "/opt/space/data/spaced/spaced",
            "/opt/space/data/spaced/spaced-svc",
            "/opt/space/bin/space-sbx-db-migrate.sh",
            "/opt/space/bin/node-manager-init.sh",
            "/opt/space/bin/node-manager-runtime-supervisor.sh",
            "/opt/space/bin/stage-guest-kernel.sh",
            "/opt/space/bin/sandbox-manager-start.sh",
            "/opt/space/etc/space-runtime-supervisor-compatibility",
            "/opt/space/etc/node-identities.sh",
            "/opt/space/guest-update",
            "/etc/space/guest-update",
            "/etc/ssl/certs/ca-certificates.crt",
            "/etc/space/build-git-sha",
        ],
    )
    worker_rev = worker_labels.get("org.opencontainers.image.revision", "")
    if re.fullmatch(r"[0-9a-f]{40,64}", worker_rev):
        for stamped_path in (
            "/opt/space/data/spaced/artifact.json",
            "/etc/space/guest-update/policy.json",
        ):
            if stamped_path not in worker_paths:
                raise AssertionError(
                    f"worker_image: stamped build ({worker_rev}) missing {stamped_path}"
                )

    _check_image(
        "rollout_mng_image",
        args.rollout_mng_image,
        expected_title="space-rollout-mng",
        expected_workdir="/space",
        expected_user="955:955",
        expected_entrypoint=["python3", "/opt/space/bin/space-rollout-mng.py"],
        expected_env_substrings=[
            "PYTHONPATH=/opt/space/python/site-packages",
        ],
        required_paths=[
            "/opt/space/bin/space-rollout-mng.py",
            "/usr/local/bin/kubectl",
            "/etc/ssl/certs/ca-certificates.crt",
            "/opt/space/python/site-packages/boto3/__init__.py",
            "/opt/space/python/site-packages/botocore/__init__.py",
            "/opt/space/python/site-packages/requests/__init__.py",
        ],
    )
    print("Verified containerd-shim-space-v2 and all 6 SPACE OCI bundle images.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
