#!/usr/bin/env python3
"""Hermetic parity test for Firecracker guest-kernel Bazel inputs.

Proves that `//:firecracker_kernel` covers every file read by the guest-kernel
Docker build and smoke scripts, matches `templates/firecracker/kernel/.gitignore`
and `templates/firecracker/kernel/ci.sh`'s `KERNEL_DIR`, and yields a valid
16-character SHA-256 digest via `bazel/guest_kernel:input_hash`.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

KERNEL_DIR = "templates/firecracker/kernel"
REQUIRED_FILES = {
    f"{KERNEL_DIR}/.gitignore",
    f"{KERNEL_DIR}/Dockerfile",
    f"{KERNEL_DIR}/build-kernel.sh",
    f"{KERNEL_DIR}/build.sh",
    f"{KERNEL_DIR}/ci.sh",
    f"{KERNEL_DIR}/smoke-boot.sh",
}


def parse_dockerfile_copy_sources(dockerfile_text: str) -> set[str]:
    """Return local build-context paths referenced by COPY instructions."""
    sources: set[str] = set()
    for raw_line in dockerfile_text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if not re.match(r"^COPY\s+", line, re.IGNORECASE):
            continue
        tokens = line.split()[1:]
        has_from = False
        positional: list[str] = []
        for token in tokens:
            if token.startswith("--from="):
                has_from = True
            elif token.startswith("--"):
                continue
            else:
                positional.append(token)
        if has_from or len(positional) < 2:
            continue
        for src in positional[:-1]:
            sources.add(f"{KERNEL_DIR}/{src.lstrip('./')}")
    return sources


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hash-file", required=True, help="Path to :input_hash output")
    parser.add_argument("inputs", nargs="+", help="Paths from //:firecracker_kernel")
    args = parser.parse_args()

    input_set = set(args.inputs)
    assert len(input_set) == len(args.inputs), (
        "duplicate paths in //:firecracker_kernel"
    )

    for rel_path in sorted(input_set):
        assert rel_path.startswith(f"{KERNEL_DIR}/"), (
            f"unexpected path outside {KERNEL_DIR}: {rel_path}"
        )
        assert not rel_path.startswith(f"{KERNEL_DIR}/output/"), (
            f"ignored build output leaked into //:firecracker_kernel: {rel_path}"
        )
        assert Path(rel_path).is_file(), f"missing declared input file: {rel_path}"

    missing_required = REQUIRED_FILES - input_set
    assert not missing_required, (
        f"//:firecracker_kernel missing required files: {sorted(missing_required)}"
    )

    # Keep .gitignore aligned with root BUILD.bazel's exclude list so
    # `//:firecracker_kernel` and `ci.sh`'s `git ls-files` cannot silently diverge.
    gitignore_lines = [
        line.strip()
        for line in Path(f"{KERNEL_DIR}/.gitignore")
        .read_text(encoding="utf-8")
        .splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    assert gitignore_lines == ["/output/"], (
        f"templates/firecracker/kernel/.gitignore changed ({gitignore_lines!r}); "
        "update //:firecracker_kernel exclude list and this test together"
    )

    ci_sh_text = Path(f"{KERNEL_DIR}/ci.sh").read_text(encoding="utf-8")
    assert f'KERNEL_DIR="{KERNEL_DIR}"' in ci_sh_text, (
        f"ci.sh KERNEL_DIR diverged from {KERNEL_DIR}"
    )

    dockerfile_text = Path(f"{KERNEL_DIR}/Dockerfile").read_text(encoding="utf-8")
    copy_sources = parse_dockerfile_copy_sources(dockerfile_text)
    assert copy_sources, "expected at least one local COPY source in Dockerfile"
    missing_copy = copy_sources - input_set
    assert not missing_copy, (
        f"Dockerfile COPY sources missing from //:firecracker_kernel: {sorted(missing_copy)}"
    )

    digest = Path(args.hash_file).read_text(encoding="utf-8").strip()
    assert re.fullmatch(r"[0-9a-f]{16}", digest), (
        f"unexpected :input_hash digest: {digest!r}"
    )

    return 0


if __name__ == "__main__":
    sys.exit(main())
