"""Builders of small OCI layouts and docker save archives for unit tests."""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import tarfile
from pathlib import Path

COMMIT = "0123456789abcdef0123456789abcdef01234567"
OTHER_COMMIT = "fedcba9876543210fedcba9876543210fedcba98"


def _member(
    name: str,
    *,
    kind: bytes = tarfile.REGTYPE,
    mode: int = 0o644,
    uid: int = 0,
    gid: int = 0,
    data: bytes = b"",
    link: str = "",
):
    info = tarfile.TarInfo(name)
    info.type = kind
    info.mode = mode
    info.uid = uid
    info.gid = gid
    info.linkname = link
    info.size = len(data) if kind == tarfile.REGTYPE else 0
    return info, (io.BytesIO(data) if kind == tarfile.REGTYPE else None)


def _layer(members) -> bytes:
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w") as tf:
        for info, data in members:
            tf.addfile(info, data)
    return raw.getvalue()


def _write_blob(root: Path, data: bytes) -> str:
    digest = hashlib.sha256(data).hexdigest()
    blobs = root / "blobs" / "sha256"
    blobs.mkdir(parents=True, exist_ok=True)
    (blobs / digest).write_bytes(data)
    return "sha256:" + digest


def make_config(*, user="", env=(), labels=None, entrypoint=None, arch="amd64"):
    runtime = {"Env": list(env), "Labels": labels or {}}
    if user:
        runtime["User"] = user
    if entrypoint:
        runtime["Entrypoint"] = entrypoint
    return {"os": "linux", "architecture": arch, "config": runtime}


def write_oci_layout(
    root: Path, config: dict, layers: list[bytes], *, gzip_layers=True
) -> str:
    root.mkdir(parents=True, exist_ok=True)
    layer_descriptors = []
    for layer in layers:
        blob = gzip.compress(layer, mtime=0) if gzip_layers else layer
        layer_descriptors.append(
            {
                "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
                "digest": _write_blob(root, blob),
                "size": len(blob),
            }
        )
    config_bytes = json.dumps(config).encode()
    manifest = {
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "config": {
            "mediaType": "application/vnd.oci.image.config.v1+json",
            "digest": _write_blob(root, config_bytes),
            "size": len(config_bytes),
        },
        "layers": layer_descriptors,
    }
    manifest_bytes = json.dumps(manifest).encode()
    digest = _write_blob(root, manifest_bytes)
    (root / "oci-layout").write_text('{"imageLayoutVersion": "1.0.0"}')
    (root / "index.json").write_text(
        json.dumps(
            {
                "schemaVersion": 2,
                "manifests": [
                    {
                        "mediaType": manifest["mediaType"],
                        "digest": digest,
                        "size": len(manifest_bytes),
                    }
                ],
            }
        )
    )
    return digest


def write_docker_archive(root: Path, config: dict, layers: list[bytes]) -> None:
    root.mkdir(parents=True, exist_ok=True)
    names = []
    for index, layer in enumerate(layers):
        name = f"layer{index}/layer.tar"
        (root / name).parent.mkdir(parents=True)
        (root / name).write_bytes(layer)
        names.append(name)
    (root / "config.json").write_text(json.dumps(config))
    (root / "manifest.json").write_text(
        json.dumps([{"Config": "config.json", "RepoTags": [], "Layers": names}])
    )


def base_layers(commit: str = COMMIT) -> list[bytes]:
    return [
        _layer(
            [
                _member("usr", kind=tarfile.DIRTYPE, mode=0o755),
                _member("usr/bin", kind=tarfile.DIRTYPE, mode=0o755),
                _member("usr/bin/tool", mode=0o755, data=b"tool v1"),
                _member("usr/bin/alias", kind=tarfile.SYMTYPE, mode=0o777, link="tool"),
                _member("etc", kind=tarfile.DIRTYPE, mode=0o755),
                _member("etc/gone", data=b"removed later"),
            ]
        ),
        _layer(
            [
                _member("etc/.wh.gone"),
                _member("space", kind=tarfile.DIRTYPE, mode=0o750, uid=950, gid=950),
                _member(
                    "space/REVISION", data=commit.encode() + b"\n", uid=950, gid=950
                ),
                _member("usr/bin/tool-hard", kind=tarfile.LNKTYPE, link="usr/bin/tool"),
            ]
        ),
    ]
