"""Check the image's installed package database independently against the apt lock."""

from __future__ import annotations

import json
import re
import sys
from collections import Counter
from email.parser import BytesParser

from bazel.verify_oci_image import (
    load_oci_image,
    read_entry_bytes,
    replay_layers,
    resolve_runfile,
)
from bazel.worker.deb_version import satisfies


def installed(image: str):
    _, layers = load_oci_image(resolve_runfile(image, expect_dir=True), "linux/amd64")
    status = read_entry_bytes(replay_layers(layers)["/var/lib/dpkg/status"])
    for record in status.strip().split(b"\n\n"):
        fields = BytesParser().parsebytes(record, headersonly=True)
        if fields["Status"] == "install ok installed":
            yield fields


def check_dependencies(pkg, base: dict[str, str]) -> None:
    for field in ("Depends", "Pre-Depends"):
        for term in re.split(r"[,|]", pkg.get(field, "")):
            name, _, constraint = term.strip().partition("(")
            name = name.strip().split(":")[0]
            if name in base and constraint:
                relation, required = constraint.rstrip(")").split()
                assert satisfies(base[name], relation, required), (
                    pkg["Package"],
                    field,
                    term,
                    base[name],
                )


def main(lock_path: str, base_image: str, worker_image: str, exceptions: str) -> None:
    lock = json.loads(resolve_runfile(lock_path).read_bytes())
    roots = lock["dependency_sets"]["worker_noble_apt"]["sets"]["amd64"]
    pending = {f"{name}={version}" for name, version in roots.items()}
    retained = set(exceptions.split(","))
    assert retained.isdisjoint(lock["packages"][key]["name"] for key in pending)
    seen = set()
    overlay = {}
    while pending:
        key = pending.pop()
        seen.add(key)
        pkg = lock["packages"][key]
        assert pkg["name"] not in overlay
        overlay[pkg["name"]] = (pkg["version"], pkg["architecture"])
        pending.update(set(pkg["depends_on"]) - seen)

    expected = {
        pkg["Package"]: (pkg["Version"], pkg["Architecture"])
        for pkg in installed(base_image)
    }
    assert retained <= expected.keys()
    assert retained <= overlay.keys()
    for name in retained:
        del overlay[name]
    expected.update(overlay)
    worker = list(installed(worker_image))
    assert Counter(
        (p["Package"], p["Version"], p["Architecture"]) for p in worker
    ) == Counter((name, version, arch) for name, (version, arch) in expected.items())
    base = {name: expected[name][0] for name in retained}
    for pkg in worker:
        check_dependencies(pkg, base)


if __name__ == "__main__":
    main(*sys.argv[1:])
