"""Add SPACE drop-ins to the two configuration files inherited from Kind."""

import json
import re
import sys
import tarfile
from pathlib import Path


def base_configs(layout: Path) -> dict[str, str]:
    """Read only the requested regular files from the pinned amd64 layout."""

    def blob(descriptor: dict) -> Path:
        algorithm, digest = descriptor["digest"].split(":")
        if algorithm != "sha256" or not re.fullmatch("[0-9a-f]{64}", digest):
            raise ValueError("expected a SHA-256 descriptor")
        return layout / "blobs" / algorithm / digest

    index = json.loads((layout / "index.json").read_bytes())
    (image,) = index["manifests"]
    manifest = json.loads(blob(image).read_bytes())
    paths = {"etc/containerd/config.toml", "etc/default/kubelet"}
    configs = {}
    for layer in manifest["layers"]:
        with tarfile.open(blob(layer), mode="r|*") as archive:
            for entry in archive:
                name = entry.name.removeprefix("./").lstrip("/")
                if name in paths:
                    if not entry.isfile():
                        raise ValueError(f"expected regular file: {name}")
                    configs[name] = archive.extractfile(entry).read().decode()
    return configs


def insert(text: str, pattern: str, replacement: str) -> str:
    result, count = re.subn(pattern, replacement, text, flags=re.MULTILINE)
    if count != 1:
        raise ValueError(f"expected one {pattern!r} in Kind base, got {count}")
    return result


def main(layout: Path, containerd: Path, kubelet: Path) -> None:
    configs = base_configs(layout)
    containerd.write_text(
        insert(
            configs["etc/containerd/config.toml"],
            "^version = 2$",
            'version = 2\nimports = ["/etc/containerd/conf.d/*.toml"]',
        )
    )
    kubelet.write_text(
        insert(
            configs["etc/default/kubelet"],
            "^KUBELET_EXTRA_ARGS=",
            "KUBELET_EXTRA_ARGS=--config-dir=/etc/kubernetes/kubelet.conf.d ",
        )
    )


if __name__ == "__main__":
    main(*map(Path, sys.argv[1:]))
