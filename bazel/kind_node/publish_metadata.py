"""Reproduce kind-node-image.sh's checkout-relative sha256sum stream."""

import hashlib
import sys
from pathlib import Path


def write_metadata(labels: Path, tags: Path, *inputs: Path) -> None:
    checksum = hashlib.sha256()
    for path in inputs:
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        checksum.update(f"{digest}  {path.as_posix()}\n".encode())
    # Historical format salt is part of the lookup key, not a layer option.
    checksum.update(b"format: zstd\n")
    tag = checksum.hexdigest()[:16]
    tags.write_text(f"{tag}\n")
    labels.write_text(
        "org.opencontainers.image.title=space-kind-node\n"
        "org.opencontainers.image.source=https://github.com/perplexityai/SPACE\n"
        f"org.opencontainers.image.version={tag}\n"
    )


if __name__ == "__main__":
    write_metadata(*map(Path, sys.argv[1:]))
