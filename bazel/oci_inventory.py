#!/usr/bin/env python3
"""Describe a container image as JSON: its config and every path's metadata.

The inventory is what the Main CI image parity check compares between the
legacy Dockerfile image and the Bazel `oci_image` built from the same commit:

- `config`: platform plus the runtime config fields (user, entrypoint, cmd,
  env, labels, exposed ports, working dir, volumes, stop signal, shell,
  healthcheck).
- `files`: the replayed filesystem (OCI whiteouts applied) with each path's
  type, mode, owner, size, content sha256 and symlink target.
- `packages`: the installed Debian packages (name to version and
  architecture) from `/var/lib/dpkg/status` and `/var/lib/dpkg/status.d/*`,
  empty for an image without a dpkg database.

Input is either an OCI image layout directory (a Bazel `oci_image` output or an
extracted Docker 25+ `docker save`) or an extracted legacy `docker save`
archive (`manifest.json` with `Config` and `Layers`). The commit the image was
built from is replaced by `<commit>` in config values and in small files, so
inventories of the same sources built at different commits compare equal.

Standard library only, so the runner's `python3` can inventory a pulled image
without Bazel.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import struct
import sys
import tarfile
from pathlib import Path
from typing import Any

# Not resolved: the runfiles symlink, not the source tree, must win imports.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from verify_oci_image import (
    FsEntry,
    _detect_tar_mode,
    load_oci_image,
    replay_layers,
)

COMMIT_PLACEHOLDER = "<commit>"
# Files up to this size have the build commit normalised before hashing; the
# stamped revision files and labels the images carry are all far smaller.
COMMIT_NORMALISE_MAX_BYTES = 64 * 1024
CONFIG_FIELDS = (
    "User",
    "Entrypoint",
    "Cmd",
    "WorkingDir",
    "ExposedPorts",
    "Volumes",
    "StopSignal",
    "Shell",
    "Healthcheck",
    "OnBuild",
)
_HASH_CHUNK = 1024 * 1024
DPKG_STATUS = "/var/lib/dpkg/status"
DPKG_STATUS_DIR = "/var/lib/dpkg/status.d/"

# Only actual Rust payloads. Scripts, tools and digest-addressed copies in
# these same images must not inherit the binary size comparison rule.
RUST_PLACEMENTS = {
    "api": {
        "/space/bin/space-" + name
        for name in ("api-svc", "db-migrator", "template-publish")
    },
    "builder": {
        "/bundle/space/bin/space-" + name
        for name in ("buildmgr", "db-migrator", "tmplmgr")
    },
    "cluster-controller": {"/space/bin/space-cluster-controller"},
    "data-plane": {"/space/bin/space-data-plane-svc"},
    "openshell-driver": {"/space/bin/space-openshell-driver-svc"},
    "worker": {
        "/opt/space/bin/space-" + name
        for name in [
            "buildmgr",
            "buildmgr-svc",
            "credmgr-svc",
            "db-migrator",
            "internal-api-svc",
            "netgtw-svc",
            "node-api-svc",
            "nodectl",
            "nodectl-svc",
            "nodemgr-svc",
            "rtmgr",
            "rtmgr-svc",
            "runtime-supervisor-svc",
            "sbxmgr",
            "sbxmgr-svc",
            "spaced-host-svc",
            "tmplmgr",
            "tmplmgr-svc",
            "volmgr",
            "volmgr-svc",
        ]
    }
    | {"/opt/space/data/spaced/spaced", "/opt/space/data/spaced/spaced-svc"},
}
_RUST_PATHS = set().union(*RUST_PLACEMENTS.values())


def elf_facts(data: bytes) -> dict[str, Any]:
    """Read Linux ELF64 little-endian executable metadata, never run the file."""

    def span(offset: int, size: int) -> bytes:
        if offset < 0 or size < 0 or offset + size > len(data):
            raise ValueError("ELF range outside file")
        return data[offset : offset + size]

    def string(table: bytes, start: int) -> str:
        end = table.find(b"\0", start)
        if end < 0:
            raise ValueError("unterminated ELF string")
        return table[start:end].decode("utf-8")

    if span(0, 7) != b"\x7fELF\x02\x01\x01":
        raise ValueError("expected a little-endian ELF64 file")
    kind, machine, version, phoff, shoff = struct.unpack("<HHI8xQQ", span(16, 32))
    ehsize, phsize, phnum, shsize, shnum, names = struct.unpack("<6H", span(52, 12))
    if kind not in (2, 3) or version != 1 or ehsize != 64 or phsize != 56 or not phnum:
        raise ValueError("invalid executable ELF header")
    if shsize != 64 or not 0 < names < shnum:
        raise ValueError("missing ELF section names")

    interpreter = None
    dynamic = None
    loads = []
    for segment, _, offset, address, _, size, _, _ in struct.iter_unpack(
        "<IIQQQQQQ", span(phoff, phsize * phnum)
    ):
        if offset + size > len(data):
            raise ValueError("truncated ELF segment")
        if segment == 1:  # PT_LOAD
            loads.append((address, offset, size))
        elif segment == 3:  # PT_INTERP
            interpreter = string(span(offset, size), 0)
        elif segment == 2:  # PT_DYNAMIC
            dynamic = span(offset, size)
    if not loads:
        raise ValueError("no loadable ELF segment")

    needed = []
    if dynamic is not None:
        if len(dynamic) % 16:
            raise ValueError("invalid ELF dynamic table")
        offsets = []
        table = length = None
        for tag, value in struct.iter_unpack("<qQ", dynamic):
            if tag == 0:
                break
            if tag == 1:  # DT_NEEDED
                offsets.append(value)
            elif tag == 5:  # DT_STRTAB is a virtual address.
                table = value
            elif tag == 10:  # DT_STRSZ
                length = value
        else:
            raise ValueError("unterminated ELF dynamic table")
        if offsets:
            if table is None or not length:
                raise ValueError("missing ELF dynamic strings")
            for address, offset, size in loads:
                if address <= table and table + length <= address + size:
                    strings = span(offset + table - address, length)
                    needed = sorted(string(strings, pos) for pos in offsets)
                    break
            else:
                raise ValueError("unmapped ELF dynamic strings")

    sections = list(struct.iter_unpack("<IIQQQQIIQQ", span(shoff, shsize * shnum)))
    strings = span(*sections[names][4:6])
    labels = [string(strings, section[0]) for section in sections]
    return {
        "class": 64,
        "machine": machine,
        "interpreter": interpreter,
        "needed": needed,
        "debug": sorted(
            name for name in labels if name.startswith((".debug_", ".zdebug_"))
        ),
        "symtab": any(section[1] == 2 for section in sections),
    }


def _is_dpkg_status(path: str) -> bool:
    return path == DPKG_STATUS or (
        path.startswith(DPKG_STATUS_DIR) and "/" not in path[len(DPKG_STATUS_DIR) :]
    )


def parse_dpkg_status(text: str) -> dict[str, dict[str, str]]:
    """Installed packages of a dpkg status file, keyed `name` or `name:arch`
    for a package installed for more than one architecture."""
    found: list[dict[str, str]] = []
    for stanza in text.split("\n\n"):
        fields: dict[str, str] = {}
        for line in stanza.splitlines():
            if line[:1] in (" ", "\t") or ":" not in line:
                continue
            key, _, value = line.partition(":")
            fields[key] = value.strip()
        if "Package" not in fields:
            continue
        # A distroless status.d entry has no Status field; dpkg's own file
        # keeps removed packages with config files as `deinstall`.
        status = fields.get("Status", "install ok installed").split()
        if status[-1:] != ["installed"]:
            continue
        found.append(
            {
                "name": fields["Package"],
                "version": fields.get("Version", ""),
                "architecture": fields.get("Architecture", ""),
            }
        )
    # The same package may be listed by more than one status file.
    found = list({(i["name"], i["architecture"]): i for i in found}.values())
    names = [item["name"] for item in found]
    packages: dict[str, dict[str, str]] = {}
    for item in found:
        key = item["name"]
        if names.count(key) > 1:
            key = f"{key}:{item['architecture']}"
        packages[key] = {
            "version": item["version"],
            "architecture": item["architecture"],
        }
    return packages


def _normalise(value: Any, commit: str | None) -> Any:
    if not commit:
        return value
    if isinstance(value, str):
        return value.replace(commit, COMMIT_PLACEHOLDER)
    if isinstance(value, list):
        return [_normalise(item, commit) for item in value]
    if isinstance(value, dict):
        return {
            _normalise(key, commit): _normalise(item, commit)
            for key, item in value.items()
        }
    return value


def load_image(image_dir: Path, platform: str) -> tuple[dict[str, Any], list[Path]]:
    """Return the image config and ordered layer paths of an image directory."""
    if (image_dir / "index.json").is_file():
        return load_oci_image(image_dir, platform)
    manifest_path = image_dir / "manifest.json"
    if not manifest_path.is_file():
        raise FileNotFoundError(
            f"{image_dir} is neither an OCI layout nor a docker save archive"
        )
    manifests = json.loads(manifest_path.read_text(encoding="utf-8"))
    if len(manifests) != 1:
        raise ValueError(f"{manifest_path}: expected exactly one image")
    manifest = manifests[0]
    root = image_dir.resolve()
    paths = [manifest["Config"], *manifest["Layers"]]
    resolved = [(image_dir / path).resolve() for path in paths]
    for path in resolved:
        path.relative_to(root)
    config = json.loads(resolved[0].read_text(encoding="utf-8"))
    return config, resolved[1:]


def config_inventory(config: dict[str, Any], commit: str | None) -> dict[str, Any]:
    runtime = config.get("config") or {}
    result: dict[str, Any] = {
        "platform": "/".join(
            part
            for part in (
                config.get("os"),
                config.get("architecture"),
                config.get("variant"),
            )
            if part
        ),
        "Env": {},
        "Labels": dict(runtime.get("Labels") or {}),
    }
    for entry in runtime.get("Env") or []:
        name, _, value = entry.partition("=")
        result["Env"][name] = value
    for field in CONFIG_FIELDS:
        value = runtime.get(field)
        if field in ("ExposedPorts", "Volumes") and value is not None:
            value = sorted(value)
        if value in (None, "", [], {}):
            continue
        result[field] = value
    return _normalise(result, commit)


def _hash_layer_files(
    layer_path: Path,
    wanted: dict[int, list[FsEntry]],
    commit: str | None,
    digests: dict[str, str],
    dpkg: dict[str, bytes],
    binaries: dict[str, dict[str, Any]],
) -> None:
    """Hash the members of one layer that won the replay, in a single pass,
    keeping the bytes of dpkg status files."""
    mode = _detect_tar_mode(layer_path).replace("r:", "r|", 1)
    commit_bytes = commit.encode() if commit else None
    with layer_path.open("rb") as raw, tarfile.open(fileobj=raw, mode=mode) as tf:
        for member in tf:
            entries = wanted.get(member.offset_data)
            if not entries or not member.isfile():
                continue
            extracted = tf.extractfile(member)
            if extracted is None:
                raise ValueError(f"cannot read {member.name} from {layer_path}")
            digest = hashlib.sha256()
            keep = [entry.path for entry in entries if _is_dpkg_status(entry.path)]
            payloads = [entry.path for entry in entries if entry.path in _RUST_PATHS]
            if keep or payloads:
                data = extracted.read()
                if payloads:
                    try:
                        facts = elf_facts(data)
                    except ValueError as exc:
                        raise ValueError(f"{payloads[0]}: {exc}") from exc
                    for path in payloads:
                        binaries[path] = facts
                for path in keep:
                    dpkg[path] = data
                if (
                    not payloads
                    and commit_bytes
                    and member.size <= COMMIT_NORMALISE_MAX_BYTES
                ):
                    data = data.replace(commit_bytes, COMMIT_PLACEHOLDER.encode())
                digest.update(data)
            elif commit_bytes and member.size <= COMMIT_NORMALISE_MAX_BYTES:
                digest.update(
                    extracted.read().replace(commit_bytes, COMMIT_PLACEHOLDER.encode())
                )
            else:
                while chunk := extracted.read(_HASH_CHUNK):
                    digest.update(chunk)
            for entry in entries:
                digests[entry.path] = "sha256:" + digest.hexdigest()


def files_inventory(
    layers: list[Path], commit: str | None, dpkg: dict[str, bytes] | None = None
) -> dict[str, dict[str, Any]]:
    entries = replay_layers(layers)
    by_layer: dict[Path, dict[int, list[FsEntry]]] = {}
    for entry in entries.values():
        if entry.kind == "file" and entry.layer_path is not None:
            by_layer.setdefault(entry.layer_path, {}).setdefault(
                entry.offset_data, []
            ).append(entry)
    digests: dict[str, str] = {}
    binaries: dict[str, dict[str, Any]] = {}
    dpkg = {} if dpkg is None else dpkg
    for layer_path in layers:
        if layer_path in by_layer:
            _hash_layer_files(
                layer_path, by_layer[layer_path], commit, digests, dpkg, binaries
            )

    files: dict[str, dict[str, Any]] = {}
    for path in sorted(entries):
        entry = entries[path]
        record: dict[str, Any] = {
            "type": entry.kind,
            "mode": f"{entry.mode & 0o7777:04o}",
            "owner": f"{entry.uid}:{entry.gid}",
        }
        if entry.kind == "file":
            record["size"] = entry.size
            record["sha256"] = digests[path]
            if path in binaries:
                record["elf"] = binaries[path]
        elif entry.kind == "symlink":
            record["link"] = _normalise(entry.linkname, commit)
        files[_normalise(path, commit)] = record
    return files


def inventory(
    image_dir: Path, *, platform: str = "linux/amd64", commit: str | None = None
) -> dict[str, Any]:
    config, layers = load_image(image_dir, platform)
    dpkg: dict[str, bytes] = {}
    files = files_inventory(layers, commit, dpkg)
    # Parsed together, so a package installed for two architectures from
    # two status.d files keeps both records.
    packages = parse_dpkg_status(
        "\n\n".join(dpkg[path].decode("utf-8", "replace") for path in sorted(dpkg))
    )
    return {
        "config": config_inventory(config, commit),
        "files": files,
        "packages": packages,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("image_dir", type=Path)
    parser.add_argument("--platform", default="linux/amd64")
    parser.add_argument(
        "--commit", help="build commit to normalise to <commit> in the output"
    )
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    result = inventory(args.image_dir, platform=args.platform, commit=args.commit)
    args.out.write_text(json.dumps(result, indent=1, sort_keys=True) + "\n")
    print(
        f"{args.image_dir}: {len(result['files'])} paths, "
        f"{len(result['packages'])} packages, "
        f"platform {result['config']['platform']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
