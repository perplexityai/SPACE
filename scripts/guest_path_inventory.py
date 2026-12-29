"""Capture policy roots inside a trusted, quiescent Linux qualification guest."""

import argparse
import json
import os
import re
import stat
import sys
from collections import deque
from pathlib import Path


def resolve(name: str) -> Path | None:
    """Resolve Linux links only through stable directories; never use driver paths."""
    if name == "/":
        return Path("/")
    if (
        not name.startswith("/")
        or len(os.fsencode(name)) > 4096
        or any(part in ("", ".", "..") for part in name[1:].split("/"))
    ):
        raise ValueError(f"invalid grant root: {name!r}")
    pending = deque(name[1:].split("/"))
    current = Path("/")
    links = 0
    while pending:
        if current in (Path("/proc"), Path("/sys")):
            raise ValueError(f"dynamic kernel path: {current}")
        parent = current.lstat()
        if (
            not stat.S_ISDIR(parent.st_mode)
            or parent.st_uid != 0
            or parent.st_mode & 0o022
        ):
            raise ValueError(f"untrusted parent: {current}")
        part = pending.popleft()
        if part in ("", "."):
            continue
        if part == "..":
            current = current.parent
            continue
        child = current / part
        try:
            info = child.lstat()
        except FileNotFoundError:
            if links:
                raise ValueError(f"unresolved link in {name}") from None
            return None
        if stat.S_ISLNK(info.st_mode):
            links += 1
            if links > 40 or info.st_uid != 0:
                raise ValueError(f"untrusted link: {child}")
            target = os.readlink(child)
            if target.startswith("/"):
                current = Path("/")
            pending.extendleft(reversed(target.split("/")))
        else:
            current = child
    return current


def capture(names: list[str]) -> list:
    """Group overlapping subtrees. A missing group is never proof of separation."""
    if not 1 <= len(names) <= 512 or len(set(names)) != len(names):
        raise ValueError("expected 1..512 distinct guest names")
    roots = {name: resolve(name) for name in sorted(names)}
    targets = {}
    owners = {}
    groups = list(range(len(roots)))
    remaining = 1_000_000
    for index, root in enumerate(sorted({r for r in roots.values() if r is not None})):
        mode = root.lstat().st_mode
        if stat.S_ISDIR(mode):
            kind = "directory"
        elif stat.S_ISREG(mode):
            kind = "file"
        elif stat.S_ISCHR(mode) or stat.S_ISBLK(mode):
            kind = "device"
        else:
            raise ValueError(f"unsupported grant type: {root}")
        # Never enumerate dynamic kernel trees or follow their magic links.
        opaque = root == Path("/") or (
            root.parts[1] in ("proc", "sys", "dev") and kind == "directory"
        )
        targets[root] = {
            "path": str(root),
            "kind": kind,
            "component": None if opaque else index,
        }
        stack = [] if opaque else [root]
        while stack:
            path = stack.pop()
            remaining -= 1
            if remaining < 0:
                raise ValueError("guest inventory traversal limit exceeded")
            info = path.lstat()
            if stat.S_ISLNK(info.st_mode):
                continue
            # A bind mount also exposes the same (device, inode). Distinct
            # device nodes can independently name the same underlying device.
            key = (info.st_dev, info.st_ino)
            if stat.S_ISCHR(info.st_mode) or stat.S_ISBLK(info.st_mode):
                key = ("device", stat.S_IFMT(info.st_mode), info.st_rdev)
            other = owners.setdefault(key, index)
            if other != index:
                left, right = groups[other], groups[index]
                if left != right:
                    groups = [left if group == right else group for group in groups]
                # Still walk directories: a second bind view can have its
                # own nested mounts, absent from the first view.
            if stat.S_ISDIR(info.st_mode):
                with os.scandir(path) as entries:
                    for child in entries:
                        if len(stack) >= remaining:
                            raise ValueError("guest inventory traversal limit exceeded")
                        stack.append(Path(child.path))
    for target in targets.values():
        if target["component"] is not None:
            target["component"] = groups[target["component"]]
    return [[name, targets.get(root)] for name, root in roots.items()]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runtime", choices=("firecracker", "cloud-hypervisor"))
    parser.add_argument("build", help="template@sha256:<full build digest>")
    parser.add_argument("paths", nargs="+")
    args = parser.parse_args()
    if sys.platform != "linux" or os.geteuid() != 0:
        parser.error("run as root in the isolated qualification guest")
    name, _, digest = args.build.partition("@")
    if not name or not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
        parser.error("expected template@sha256:<full build digest>")
    variant = {"runtime": args.runtime, "name": name, "artifact_digest": digest}
    print(json.dumps({"version": 1, "variant": variant, "roots": capture(args.paths)}))


if __name__ == "__main__":
    main()
