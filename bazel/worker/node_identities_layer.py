#!/usr/bin/env python3
"""Build a deterministic OCI tar layer adding SPACE worker identities to /etc/passwd and /etc/group."""

from __future__ import annotations

import argparse
import io
import json
import os
import re
import tarfile
from pathlib import Path

_ASSIGN_RE = re.compile(r"^([A-Z0-9_]+)=([^\s#\"']+)$")
_BLOCK_RE = re.compile(r'^([A-Z0-9_]+)="\n(.*?)\n"$', re.MULTILINE | re.DOTALL)
_VAR_RE = re.compile(r"\$([A-Z0-9_]+)")


def parse_node_identities(text: str) -> tuple[list[tuple[str, int]], list[tuple[str, int, str]]]:
    """Parse SPACE_GROUP_SPECS and SPACE_USER_SPECS from infra/space/identity/node-identities.sh."""
    scalars: dict[str, str] = {}
    for line in text.splitlines():
        m = _ASSIGN_RE.match(line.strip())
        if m:
            scalars[m.group(1)] = m.group(2)

    blocks = {m.group(1): m.group(2) for m in _BLOCK_RE.finditer(text)}
    if "SPACE_GROUP_SPECS" not in blocks or "SPACE_USER_SPECS" not in blocks:
        raise ValueError("node-identities.sh is missing SPACE_GROUP_SPECS or SPACE_USER_SPECS")

    groups: list[tuple[str, int]] = []
    for raw in blocks["SPACE_GROUP_SPECS"].splitlines():
        spec = raw.strip()
        if not spec:
            continue
        name, gid_str = spec.split(":", 1)
        groups.append((name, int(gid_str)))

    def _expand(val: str) -> str:
        return _VAR_RE.sub(lambda m: scalars[m.group(1)], val)

    users: list[tuple[str, int, str]] = []
    for raw in blocks["SPACE_USER_SPECS"].splitlines():
        spec = _expand(raw.strip())
        if not spec:
            continue
        _alias, user, uid_str, group = spec.split(":", 3)
        users.append((user, int(uid_str), group))

    return groups, users


def _read_oci_base_etc(oci_dir: Path) -> tuple[str, str]:
    """Extract /etc/passwd and /etc/group from an OCI image layout directory."""
    index = json.loads((oci_dir / "index.json").read_text(encoding="utf-8"))
    manifest_desc = index["manifests"][0]
    manifest_digest = manifest_desc["digest"].split(":", 1)[1]
    manifest = json.loads((oci_dir / "blobs" / "sha256" / manifest_digest).read_text(encoding="utf-8"))

    # Handle OCI image index pointing to a platform manifest list.
    if "manifests" in manifest:
        chosen = None
        for m in manifest["manifests"]:
            plat = m.get("platform") or {}
            if plat.get("os") == "linux" and plat.get("architecture") == "amd64":
                chosen = m
                break
        if chosen is None:
            chosen = manifest["manifests"][0]
        manifest_digest = chosen["digest"].split(":", 1)[1]
        manifest = json.loads((oci_dir / "blobs" / "sha256" / manifest_digest).read_text(encoding="utf-8"))

    passwd_text: str | None = None
    group_text: str | None = None
    for layer in manifest.get("layers", []):
        layer_digest = layer["digest"].split(":", 1)[1]
        layer_path = oci_dir / "blobs" / "sha256" / layer_digest
        with tarfile.open(layer_path, "r:*") as tf:
            for member in tf.getmembers():
                norm = member.name.lstrip("./")
                if norm == "etc/passwd":
                    f = tf.extractfile(member)
                    if f is not None:
                        passwd_text = f.read().decode("utf-8")
                elif norm == "etc/group":
                    f = tf.extractfile(member)
                    if f is not None:
                        group_text = f.read().decode("utf-8")

    if passwd_text is None or group_text is None:
        raise RuntimeError(f"Could not find /etc/passwd and /etc/group in OCI layout {oci_dir}")
    return passwd_text, group_text


def merge_identities(
    base_passwd: str,
    base_group: str,
    groups: list[tuple[str, int]],
    users: list[tuple[str, int, str]],
) -> tuple[str, str]:
    """Append SPACE groups and users to base /etc/group and /etc/passwd."""
    existing_groups = {line.split(":", 1)[0]: int(line.split(":")[2]) for line in base_group.splitlines() if line.strip()}
    existing_users = {line.split(":", 1)[0]: int(line.split(":")[2]) for line in base_passwd.splitlines() if line.strip()}

    group_lines = [line for line in base_group.splitlines() if line.strip()]
    gid_by_name = dict(existing_groups)
    for name, gid in groups:
        if name in existing_groups:
            if existing_groups[name] != gid:
                raise ValueError(f"Group {name} already exists with GID {existing_groups[name]} != {gid}")
            continue
        group_lines.append(f"{name}:x:{gid}:")
        gid_by_name[name] = gid

    passwd_lines = [line for line in base_passwd.splitlines() if line.strip()]
    for user, uid, group_name in users:
        if group_name not in gid_by_name:
            raise ValueError(f"Primary group {group_name} for user {user} not found")
        primary_gid = gid_by_name[group_name]
        if user in existing_users:
            if existing_users[user] != uid:
                raise ValueError(f"User {user} already exists with UID {existing_users[user]} != {uid}")
            continue
        passwd_lines.append(f"{user}:x:{uid}:{primary_gid}::/nonexistent:/usr/sbin/nologin")

    return "\n".join(passwd_lines) + "\n", "\n".join(group_lines) + "\n"


def write_layer_tar(out_tar: Path, passwd_text: str, group_text: str) -> None:
    out_tar.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(out_tar, "w") as tf:
        for rel_path, content in [("etc/passwd", passwd_text), ("etc/group", group_text)]:
            data = content.encode("utf-8")
            info = tarfile.TarInfo(name=rel_path)
            info.size = len(data)
            info.mode = 0o644
            info.uid = 0
            info.gid = 0
            info.uname = "root"
            info.gname = "root"
            info.mtime = 0
            tf.addfile(info, io.BytesIO(data))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-oci-dir", required=True, type=Path)
    parser.add_argument("--identities-sh", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()

    groups, users = parse_node_identities(args.identities_sh.read_text(encoding="utf-8"))
    base_passwd, base_group = _read_oci_base_etc(args.base_oci_dir)
    merged_passwd, merged_group = merge_identities(base_passwd, base_group, groups, users)
    write_layer_tar(args.out, merged_passwd, merged_group)


if __name__ == "__main__":
    main()
