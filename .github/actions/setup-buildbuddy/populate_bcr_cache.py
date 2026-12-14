#!/usr/bin/env python3
"""Populate a Bazel --repository_cache directory with BCR files from MODULE.bazel.lock.

Bazel 9's --repo_contents_cache only caches reproducible repository rule outputs,
not Bzlmod registry files (MODULE.bazel, source.json, bazel_registry.json).
Pre-populating --repository_cache solely from MODULE.bazel.lock's
registryFileHashes gives every CI job instant BCR hits (~3.5-4s saved) while
keeping the GitHub Actions cache archive tiny (~300 KB compressed) instead of
saving multi-GB downloaded archives alongside it.
"""

from __future__ import annotations

import concurrent.futures
import hashlib
import json
import os
import re
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

_HEX_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_MAX_WORKERS = 16
_MAX_ATTEMPTS = 3
_TIMEOUT_SECS = 30


def _download_one(url: str, sha256: str, sha_root: Path) -> tuple[bool, int]:
    dest = sha_root / sha256 / "file"
    if dest.is_file():
        return (False, dest.stat().st_size)

    last_err: Exception | None = None
    for attempt in range(1, _MAX_ATTEMPTS + 1):
        try:
            req = urllib.request.Request(
                url,
                headers={"User-Agent": "space-ci-bcr-cache/1"},
            )
            with urllib.request.urlopen(req, timeout=_TIMEOUT_SECS) as resp:
                data = resp.read()
            actual = hashlib.sha256(data).hexdigest()
            if actual != sha256:
                raise ValueError(
                    f"SHA-256 mismatch for {url}: expected {sha256}, got {actual}"
                )
            dest.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp_path = tempfile.mkstemp(dir=dest.parent, prefix=".tmp-")
            try:
                with os.fdopen(fd, "wb") as f:
                    f.write(data)
                os.replace(tmp_path, dest)
            except BaseException:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
                raise
            return (True, len(data))
        except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
            last_err = exc
            if attempt < _MAX_ATTEMPTS:
                time.sleep(0.5 * attempt)

    raise RuntimeError(f"Failed to fetch {url}: {last_err}")


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print(
            f"Usage: {argv[0]} <MODULE.bazel.lock> <repository_cache_dir>",
            file=sys.stderr,
        )
        return 2

    lockfile_path = Path(argv[1])
    cache_dir = Path(argv[2])
    sha_root = cache_dir / "content_addressable" / "sha256"
    sha_root.mkdir(parents=True, exist_ok=True)

    lock = json.loads(lockfile_path.read_text(encoding="utf-8"))
    registry_hashes: dict[str, str | None] = lock.get("registryFileHashes", {})

    # Deduplicate by sha256 while ignoring null (404 negative-cache) entries.
    by_sha: dict[str, str] = {}
    for url, digest in registry_hashes.items():
        if isinstance(digest, str) and _HEX_SHA256_RE.match(digest):
            by_sha.setdefault(digest, url)

    t0 = time.monotonic()
    downloaded = 0
    total_bytes = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=_MAX_WORKERS) as pool:
        futures = {
            pool.submit(_download_one, url, digest, sha_root): url
            for digest, url in by_sha.items()
        }
        for future in concurrent.futures.as_completed(futures):
            was_downloaded, size = future.result()
            if was_downloaded:
                downloaded += 1
            total_bytes += size

    elapsed = time.monotonic() - t0
    print(
        f"Populated BCR repository cache: {len(by_sha)} entries "
        f"({downloaded} downloaded, {total_bytes / 1024:.1f} KiB) in {elapsed:.2f}s"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
