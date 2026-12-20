"""Merge an OCI base's dpkg database with a tar of installed deb control records."""

from __future__ import annotations

import argparse
from pathlib import Path

from bazel.verify_oci_image import load_oci_image, read_entry_bytes, replay_layers


def records(layers: list[Path]) -> dict[bytes, bytes]:
    entry = replay_layers(layers)["/var/lib/dpkg/status"]
    result = {}
    for paragraph in read_entry_bytes(entry).strip(b"\n").split(b"\n\n"):
        if not paragraph:
            continue
        # dpkg may use non-UTF-8 descriptions. Keep the whole record verbatim.
        # These images have a single architecture, so package names are unique.
        name = next(
            line for line in paragraph.splitlines() if line.startswith(b"Package: ")
        )
        # A shared dependency can occur in multiple package filegroups.
        if result.setdefault(name, paragraph) != paragraph:
            raise ValueError(f"Conflicting package records for {name!r}")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path)
    parser.add_argument("controls", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    _, layers = load_oci_image(args.base, "linux/amd64")
    installed = records(layers) | records([args.controls])
    args.output.write_bytes(
        b"".join(installed[name] + b"\n\n" for name in sorted(installed))
    )


if __name__ == "__main__":
    main()
