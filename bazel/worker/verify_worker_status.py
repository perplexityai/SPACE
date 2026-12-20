"""Check the image's installed package database independently against the apt lock."""

from __future__ import annotations

import json
import sys
from collections import Counter

from bazel.verify_oci_image import (
    load_oci_image,
    read_entry_bytes,
    replay_layers,
    resolve_runfile,
)


def installed(image: str) -> list[tuple[str, str, str]]:
    _, layers = load_oci_image(resolve_runfile(image, expect_dir=True), "linux/amd64")
    status = read_entry_bytes(replay_layers(layers)["/var/lib/dpkg/status"])
    packages = []
    for record in status.decode("utf-8", "replace").strip().split("\n\n"):
        fields = dict(
            line.split(": ", 1)
            for line in record.splitlines()
            if ": " in line and not line[0].isspace()
        )
        if fields["Status"] == "install ok installed":
            packages.append(
                (fields["Package"], fields["Version"], fields["Architecture"])
            )
    return packages


def main(lock_path: str, base: str, worker: str) -> None:
    lock = json.loads(resolve_runfile(lock_path).read_bytes())
    roots = lock["dependency_sets"]["worker_noble_apt"]["sets"]["amd64"]
    pending = {f"{name}={version}" for name, version in roots.items()}
    seen = set()
    overlay = {}
    while pending:
        key = pending.pop()
        seen.add(key)
        pkg = lock["packages"][key]
        assert pkg["name"] not in overlay
        overlay[pkg["name"]] = (pkg["version"], pkg["architecture"])
        pending.update(set(pkg["depends_on"]) - seen)

    expected = {name: (version, arch) for name, version, arch in installed(base)}
    expected.update(overlay)
    assert Counter(installed(worker)) == Counter(
        (name, version, arch) for name, (version, arch) in expected.items()
    )


if __name__ == "__main__":
    main(*sys.argv[1:])
