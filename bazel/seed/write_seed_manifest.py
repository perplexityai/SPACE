"""Generate deterministic SHA-256 checksum and manifest JSON for the seed rootfs."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

_CHUNK_SIZE = 1024 * 1024  # 1 MiB streaming reads


def compute_sha256(path: Path) -> str:
    """Compute the lowercase hex SHA-256 digest of a file."""
    hasher = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(_CHUNK_SIZE)
            if not chunk:
                break
            hasher.update(chunk)
    return hasher.hexdigest()


def build_seed_manifest(
    *,
    arch: str,
    rootfs_sha256: str,
    rootfs_file: str = "rootfs.ext4",
) -> dict[str, object]:
    """Build the deterministic, timestamp-free immutable seed manifest payload."""
    return {
        "schema_version": 1,
        "immutable": True,
        "arch": arch,
        "rootfs_file": rootfs_file,
        "rootfs_sha256": rootfs_sha256,
    }


def write_seed_artifacts(
    *,
    rootfs_path: Path,
    arch: str,
    sha256_out: Path,
    manifest_out: Path,
    rootfs_file: str = "rootfs.ext4",
) -> tuple[str, dict[str, object]]:
    """Compute the rootfs SHA-256 and write rootfs.ext4.sha256 and seed-manifest.json."""
    digest = compute_sha256(rootfs_path)
    manifest = build_seed_manifest(
        arch=arch,
        rootfs_sha256=digest,
        rootfs_file=rootfs_file,
    )

    sha256_out.parent.mkdir(parents=True, exist_ok=True)
    sha256_out.write_text(f"{digest}  {rootfs_file}\n", encoding="utf-8")

    manifest_out.parent.mkdir(parents=True, exist_ok=True)
    manifest_out.write_text(
        json.dumps(manifest, indent=2) + "\n",
        encoding="utf-8",
    )
    return digest, manifest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rootfs", required=True, type=Path)
    parser.add_argument("--arch", required=True)
    parser.add_argument("--rootfs-file", default="rootfs.ext4")
    parser.add_argument("--sha256-out", required=True, type=Path)
    parser.add_argument("--manifest-out", required=True, type=Path)
    args = parser.parse_args()

    write_seed_artifacts(
        rootfs_path=args.rootfs,
        arch=args.arch,
        sha256_out=args.sha256_out,
        manifest_out=args.manifest_out,
        rootfs_file=args.rootfs_file,
    )


if __name__ == "__main__":
    main()
