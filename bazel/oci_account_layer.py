#!/usr/bin/env python3
"""Build a deterministic OCI tar layer that adds accounts to a base image.

The layer holds the base image's account files with the new entries appended
the way `groupadd` and `useradd` append them, plus optional home directories
populated from the base image's /etc/skel, as `useradd --create-home` does.

Usage:
    oci_account_layer.py --base-oci-dir DIR --out layer.tar \
        --group NAME:GID --user NAME:UID:GROUP:HOME:SHELL \
        [--home PATH:MODE:UID:GID] [--shadow]
"""

from __future__ import annotations

import argparse
import io
import tarfile
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

try:
    from verify_oci_image import load_oci_image, read_entry_bytes, replay_layers
except (
    ImportError
):  # pragma: no cover - allows standalone pytest invocation from repo root
    from bazel.verify_oci_image import load_oci_image, read_entry_bytes, replay_layers

# The `shadow` group owns /etc/shadow and /etc/gshadow on Debian and Ubuntu.
_SHADOW_GID = 42
_SKEL = "etc/skel"


@dataclass(frozen=True)
class Group:
    """A group to append to /etc/group (and /etc/gshadow)."""

    name: str
    gid: int


@dataclass(frozen=True)
class User:
    """A user to append to /etc/passwd (and /etc/shadow)."""

    name: str
    uid: int
    group: str
    home: str
    shell: str


@dataclass(frozen=True)
class Home:
    """A home directory to create and populate from the base /etc/skel."""

    path: str
    mode: int
    uid: int
    gid: int


@dataclass(frozen=True)
class LayerEntry:
    """One tar member: a regular file when `data` is set, else a directory."""

    path: str
    mode: int
    uid: int = 0
    gid: int = 0
    data: bytes | None = None


def _names_and_ids(text: str) -> dict[str, int]:
    return {
        fields[0]: int(fields[2])
        for fields in (line.split(":") for line in text.splitlines() if line.strip())
    }


def _append(text: str, lines: list[str]) -> str:
    kept = [line for line in text.splitlines() if line.strip()]
    return "\n".join(kept + lines) + "\n"


def merge_accounts(
    base: dict[str, str],
    groups: list[Group],
    users: list[User],
    *,
    shadow: bool,
) -> dict[str, str]:
    """Append groups and users to the base account files.

    `base` maps `passwd`, `group` and, with `shadow`, `shadow` and `gshadow`
    to their text. A group or user that the base already has with the same
    id is left as is; with another id it is an error. With `shadow`, users
    get a locked password and an empty last-change field, and groups a locked
    password.
    """
    existing_groups = _names_and_ids(base["group"])
    existing_users = _names_and_ids(base["passwd"])

    gid_by_name = dict(existing_groups)
    group_lines: list[str] = []
    gshadow_lines: list[str] = []
    for group in groups:
        if group.name in existing_groups:
            if existing_groups[group.name] != group.gid:
                raise ValueError(
                    f"Group {group.name} already exists with GID {existing_groups[group.name]} != {group.gid}"
                )
            continue
        group_lines.append(f"{group.name}:x:{group.gid}:")
        gshadow_lines.append(f"{group.name}:!::")
        gid_by_name[group.name] = group.gid

    passwd_lines: list[str] = []
    shadow_lines: list[str] = []
    for user in users:
        if user.group not in gid_by_name:
            raise ValueError(
                f"Primary group {user.group} for user {user.name} not found"
            )
        if user.name in existing_users:
            if existing_users[user.name] != user.uid:
                raise ValueError(
                    f"User {user.name} already exists with UID {existing_users[user.name]} != {user.uid}"
                )
            continue
        passwd_lines.append(
            f"{user.name}:x:{user.uid}:{gid_by_name[user.group]}::{user.home}:{user.shell}"
        )
        shadow_lines.append(f"{user.name}:!:::::::")

    merged = {
        "passwd": _append(base["passwd"], passwd_lines),
        "group": _append(base["group"], group_lines),
    }
    if shadow:
        merged["shadow"] = _append(base["shadow"], shadow_lines)
        merged["gshadow"] = _append(base["gshadow"], gshadow_lines)
    return merged


def account_entries(merged: dict[str, str]) -> list[LayerEntry]:
    """The layer entries for the merged account files, with Debian's modes and owners."""
    owners = {
        "passwd": (0o644, 0),
        "group": (0o644, 0),
        "shadow": (0o640, _SHADOW_GID),
        "gshadow": (0o640, _SHADOW_GID),
    }
    entries = []
    for name in ("passwd", "group", "shadow", "gshadow"):
        if name in merged:
            mode, gid = owners[name]
            entries.append(
                LayerEntry(
                    path=f"etc/{name}",
                    mode=mode,
                    gid=gid,
                    data=merged[name].encode("utf-8"),
                )
            )
    return entries


def home_entries(home: Home, skel: dict[str, bytes]) -> list[LayerEntry]:
    """The home directory and the base /etc/skel files copied into it, owned by the user."""
    root = home.path.strip("/")
    entries = [LayerEntry(path=root, mode=home.mode, uid=home.uid, gid=home.gid)]
    for rel in sorted(skel):
        if "/" in rel:
            raise ValueError(
                f"/etc/skel/{rel}: nested skel directories are not supported"
            )
        entries.append(
            LayerEntry(
                path=f"{root}/{rel}",
                mode=0o644,
                uid=home.uid,
                gid=home.gid,
                data=skel[rel],
            )
        )
    return entries


def write_layer_tar(out_tar: Path, entries: list[LayerEntry]) -> None:
    """Write `entries` in order as a reproducible tar (mtime 0, numeric owners only)."""
    out_tar.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(out_tar, "w") as tf:
        for entry in entries:
            info = tarfile.TarInfo(name=entry.path)
            info.mode = entry.mode
            info.uid = entry.uid
            info.gid = entry.gid
            info.uname = "root" if entry.uid == 0 else ""
            info.gname = "root" if entry.gid == 0 else ""
            info.mtime = 0
            if entry.data is None:
                info.type = tarfile.DIRTYPE
                tf.addfile(info)
            else:
                info.size = len(entry.data)
                tf.addfile(info, io.BytesIO(entry.data))


def build_layer(
    base_oci_dir: Path,
    out_tar: Path,
    groups: list[Group],
    users: list[User],
    homes: list[Home],
    *,
    shadow: bool,
) -> None:
    """Read the base image's account files and skel, append the accounts and write the layer."""
    names = ["passwd", "group"] + (["shadow", "gshadow"] if shadow else [])
    wanted_files = {f"etc/{name}" for name in names}
    _config, layers = load_oci_image(base_oci_dir, "linux/amd64")
    base = {
        path.lstrip("/"): read_entry_bytes(entry)
        for path, entry in replay_layers(layers).items()
        if entry.kind == "file"
        and (
            path.lstrip("/") in wanted_files
            or (bool(homes) and path.startswith("/" + _SKEL + "/"))
        )
    }
    missing = sorted(wanted_files - base.keys())
    if missing:
        raise RuntimeError(
            f"Could not find {', '.join('/' + m for m in missing)} in OCI layout {base_oci_dir}"
        )
    merged = merge_accounts(
        {name: base[f"etc/{name}"].decode("utf-8") for name in names},
        groups,
        users,
        shadow=shadow,
    )
    skel = {
        str(PurePosixPath(p).relative_to(_SKEL)): data
        for p, data in base.items()
        if p.startswith(_SKEL + "/")
    }
    entries = account_entries(merged)
    for home in homes:
        entries.extend(home_entries(home, skel))
    write_layer_tar(out_tar, entries)


def _parse_group(spec: str) -> Group:
    name, gid = spec.split(":")
    return Group(name, int(gid))


def _parse_user(spec: str) -> User:
    name, uid, group, home, shell = spec.split(":")
    return User(name, int(uid), group, home, shell)


def _parse_home(spec: str) -> Home:
    path, mode, uid, gid = spec.split(":")
    return Home(path, int(mode, 8), int(uid), int(gid))


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--base-oci-dir", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument(
        "--group", action="append", default=[], type=_parse_group, help="NAME:GID"
    )
    parser.add_argument(
        "--user",
        action="append",
        default=[],
        type=_parse_user,
        help="NAME:UID:GROUP:HOME:SHELL",
    )
    parser.add_argument(
        "--home",
        action="append",
        default=[],
        type=_parse_home,
        help="PATH:MODE:UID:GID, filled from /etc/skel",
    )
    parser.add_argument(
        "--shadow", action="store_true", help="also write /etc/shadow and /etc/gshadow"
    )
    args = parser.parse_args()
    build_layer(
        args.base_oci_dir,
        args.out,
        args.group,
        args.user,
        args.home,
        shadow=args.shadow,
    )


if __name__ == "__main__":
    main()
