#!/usr/bin/env python3
"""Build a deterministic OCI tar layer adding SPACE worker identities to the account files.

Dockerfile.worker runs `groupadd -g GID GROUP` for each group, then `useradd
--system --no-create-home --uid UID --gid GROUP --shell /usr/sbin/nologin
USER` for each user, so users get useradd's default home /home/USER, and
the layer writes /etc/passwd, /etc/group, /etc/shadow and /etc/gshadow as
those tools leave them. `--group` appends groups that packages' maintainer
scripts add later.
"""

from __future__ import annotations

import argparse
import re
from pathlib import Path

try:
    import oci_account_layer
except ImportError:  # pragma: no cover - allows standalone pytest invocation from repo root
    from bazel import oci_account_layer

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


def space_accounts(
    groups: list[tuple[str, int]],
    users: list[tuple[str, int, str]],
) -> tuple[list[oci_account_layer.Group], list[oci_account_layer.User]]:
    """The SPACE groups and users as `oci_account_layer` accounts."""
    return (
        [oci_account_layer.Group(name, gid) for name, gid in groups],
        [
            oci_account_layer.User(user, uid, group, f"/home/{user}", "/usr/sbin/nologin")
            for user, uid, group in users
        ],
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-oci-dir", required=True, type=Path)
    parser.add_argument("--identities-sh", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument(
        "--group",
        action="append",
        default=[],
        help="NAME:GID of a group to append after the SPACE groups",
    )
    args = parser.parse_args()

    groups, users = space_accounts(
        *parse_node_identities(args.identities_sh.read_text(encoding="utf-8"))
    )
    groups += [oci_account_layer.Group(name, int(gid)) for name, gid in (spec.split(":") for spec in args.group)]
    oci_account_layer.build_layer(
        args.base_oci_dir, args.out, groups, users, [], shadow=True
    )


if __name__ == "__main__":
    main()
