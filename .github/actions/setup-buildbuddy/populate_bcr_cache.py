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
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

_HEX_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_MAX_WORKERS = 16
_MAX_ATTEMPTS = 3
_PER_REQUEST_TIMEOUT_SECS = 10.0
_OVERALL_DEADLINE_SECS = 30.0


def _download_one(
    url: str,
    sha256: str,
    sha_root: Path,
    deadline: float,
    cancel_event: threading.Event,
) -> tuple[bool, int]:
    dest = sha_root / sha256 / "file"
    if dest.is_file():
        return (False, dest.stat().st_size)

    last_err: Exception | None = None
    for attempt in range(1, _MAX_ATTEMPTS + 1):
        if cancel_event.is_set():
            raise TimeoutError("Aborted after prior failure or deadline")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(
                f"Overall deadline ({_OVERALL_DEADLINE_SECS:.0f}s) exceeded before fetching {url}"
            )
        try:
            req = urllib.request.Request(
                url,
                headers={"User-Agent": "space-ci-bcr-cache/1"},
            )
            req_timeout = min(_PER_REQUEST_TIMEOUT_SECS, max(0.5, remaining))
            with urllib.request.urlopen(req, timeout=req_timeout) as resp:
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
                backoff = min(0.5 * attempt, max(0.0, deadline - time.monotonic()))
                if backoff <= 0 or cancel_event.wait(backoff):
                    break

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
    deadline = t0 + _OVERALL_DEADLINE_SECS
    cancel_event = threading.Event()
    downloaded = 0
    total_bytes = 0
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=_MAX_WORKERS)
    try:
        futures = {
            pool.submit(_download_one, url, digest, sha_root, deadline, cancel_event): url
            for digest, url in by_sha.items()
        }
        for future in concurrent.futures.as_completed(
            futures, timeout=max(0.0, deadline - time.monotonic())
        ):
            was_downloaded, size = future.result()
            if was_downloaded:
                downloaded += 1
            total_bytes += size
    except (concurrent.futures.TimeoutError, Exception) as exc:
        cancel_event.set()
        pool.shutdown(wait=False, cancel_futures=True)
        print(f"BCR cache population aborted: {exc}", file=sys.stderr)
        return 1
    else:
        pool.shutdown(wait=True)

    elapsed = time.monotonic() - t0
    print(
        f"Populated BCR repository cache: {len(by_sha)} entries "
        f"({downloaded} downloaded, {total_bytes / 1024:.1f} KiB) in {elapsed:.2f}s"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
