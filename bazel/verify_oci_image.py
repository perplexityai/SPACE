#!/usr/bin/env python3
"""Verify an OCI image layout directory against container-structure-test YAML specs.

Supports `schemaVersion: "2.0.0"` specs containing `metadataTest`,
`fileExistenceTests`, and `fileContentTests` by reading the OCI image layout
directly (`index.json` -> manifest -> config JSON + layer tarballs) without
assembling an uncompressed Docker-save tarball or extracting layer payloads.
"""

from __future__ import annotations

import argparse
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
import json
import os
from pathlib import Path
import posixpath
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
from typing import Any

import yaml

try:
    from python.runfiles import Runfiles
except ImportError:  # pragma: no cover - allows standalone invocation outside Bazel
    Runfiles = None

_SUPPORTED_TOP_LEVEL_KEYS = frozenset(
    {
        "schemaVersion",
        "metadataTest",
        "fileExistenceTests",
        "fileContentTests",
    }
)
_SUPPORTED_METADATA_KEYS = frozenset(
    {
        "workdir",
        "user",
        "entrypoint",
        "cmd",
        "exposedPorts",
        "unexposedPorts",
        "volumes",
        "unmountedVolumes",
        "envVars",
        "unboundEnvVars",
        "labels",
    }
)
_MAX_SYMLINK_HOPS = 40
_ZSTD_MODE = "r:zst"
_OCI_DIGEST_RE = re.compile(r"^[a-z0-9]+(?:[+._-][a-z0-9]+)*:[a-fA-F0-9]+$")


@dataclass(slots=True)
class FsEntry:
    """Single entry in the replayed OCI container filesystem."""

    path: str
    kind: str  # "file", "dir", "symlink", "chr", "blk", "fifo"
    mode: int  # permission + special bits (0o7777)
    uid: int
    gid: int
    linkname: str = ""
    layer_path: Path | None = None
    layer_mode: str = "r:"
    member_name: str = ""
    offset_data: int = 0
    size: int = 0

    def filemode_str(self) -> str:
        type_bits = {
            "file": stat.S_IFREG,
            "dir": stat.S_IFDIR,
            "symlink": stat.S_IFLNK,
            "chr": stat.S_IFCHR,
            "blk": stat.S_IFBLK,
            "fifo": stat.S_IFIFO,
        }.get(self.kind, 0)
        return stat.filemode(type_bits | (self.mode & 0o7777))


def resolve_runfile(raw_path: str, *, expect_dir: bool = False) -> Path:
    """Resolve a direct path or Bazel rlocationpath."""
    direct = Path(raw_path)
    if direct.exists():
        return direct

    if Runfiles is None:
        raise FileNotFoundError(
            f"path '{raw_path}' does not exist and Bazel runfiles library is unavailable"
        )
    runfiles = Runfiles.Create()
    if runfiles is None:
        raise FileNotFoundError(
            f"failed to initialize Bazel runfiles while resolving '{raw_path}'"
        )

    resolved = runfiles.Rlocation(raw_path)
    if resolved:
        candidate = Path(resolved)
        if candidate.exists():
            return candidate

    if expect_dir:
        index_resolved = runfiles.Rlocation(f"{raw_path.rstrip('/')}/index.json")
        if index_resolved:
            candidate = Path(index_resolved).parent
            if candidate.is_dir():
                return candidate

    raise FileNotFoundError(f"failed to resolve Bazel runfile '{raw_path}'")


def normalize_path(name: str) -> str:
    """Normalize a tar member or test path into a canonical POSIX absolute path."""
    cleaned = posixpath.normpath("/" + name.lstrip("/"))
    return cleaned if cleaned.startswith("/") else "/" + cleaned


def _blob_path(image_dir: Path, digest: str) -> Path:
    if not isinstance(digest, str) or not _OCI_DIGEST_RE.fullmatch(digest):
        raise ValueError(f"invalid OCI digest '{digest}'")
    algo, hex_digest = digest.split(":", 1)
    blobs_root = (image_dir / "blobs").resolve()
    candidate = Path(os.path.normpath(str(blobs_root / algo / hex_digest)))
    try:
        candidate.relative_to(blobs_root)
    except ValueError as exc:
        raise ValueError(
            f"OCI blob path for digest '{digest}' escapes '{blobs_root}'"
        ) from exc
    if candidate == blobs_root:
        raise ValueError(f"invalid OCI digest '{digest}'")
    if not candidate.is_symlink():
        resolved = candidate.resolve()
        try:
            resolved.relative_to(blobs_root)
        except ValueError as exc:
            raise ValueError(
                f"OCI blob path for digest '{digest}' escapes '{blobs_root}'"
            ) from exc
    if not candidate.is_file():
        raise FileNotFoundError(f"OCI blob missing for digest '{digest}': {candidate}")
    return candidate


def _parse_platform(platform: str) -> tuple[str, str, str | None]:
    parts = platform.split("/")
    if len(parts) == 2:
        return parts[0], parts[1], None
    if len(parts) == 3:
        return parts[0], parts[1], parts[2]
    raise ValueError(f"invalid platform '{platform}' (expected os/arch[/variant])")


def _select_descriptor(
    descriptors: list[dict[str, Any]], platform: str | None
) -> dict[str, Any]:
    if not descriptors:
        raise ValueError("OCI index contains no manifests")
    if platform is None or len(descriptors) == 1:
        return descriptors[0]

    want_os, want_arch, want_variant = _parse_platform(platform)
    for desc in descriptors:
        plat = desc.get("platform") or {}
        if plat.get("os") != want_os or plat.get("architecture") != want_arch:
            continue
        if want_variant is not None and plat.get("variant") != want_variant:
            continue
        return desc
    raise ValueError(
        f"no OCI manifest matching platform '{platform}' in index"
    )


def load_oci_image(
    image_dir: Path, platform: str | None = None
) -> tuple[dict[str, Any], list[Path]]:
    """Load the image config JSON and ordered layer blob paths from an OCI layout."""
    index_path = image_dir / "index.json"
    if not index_path.is_file():
        raise FileNotFoundError(f"missing OCI index.json in '{image_dir}'")

    doc = json.loads(index_path.read_text(encoding="utf-8"))
    while "manifests" in doc and "layers" not in doc:
        desc = _select_descriptor(doc["manifests"], platform)
        doc = json.loads(_blob_path(image_dir, desc["digest"]).read_text(encoding="utf-8"))

    if "config" not in doc or "layers" not in doc:
        raise ValueError(f"unexpected OCI manifest structure in '{image_dir}'")

    config = json.loads(
        _blob_path(image_dir, doc["config"]["digest"]).read_text(encoding="utf-8")
    )
    layers = [_blob_path(image_dir, layer["digest"]) for layer in doc.get("layers", [])]
    return config, layers


def _detect_tar_mode(layer_path: Path) -> str:
    with layer_path.open("rb") as fh:
        magic = fh.read(6)
    if magic[:2] == b"\x1f\x8b":
        return "r:gz"
    if magic[:3] == b"BZh":
        return "r:bz2"
    if magic[:6] == b"\xfd7zXZ\x00":
        return "r:xz"
    if len(magic) >= 4 and (
        magic[:4] == b"\x28\xb5\x2f\xfd"
        or (0x50 <= magic[0] <= 0x5F and magic[1:4] == b"\x2a\x4d\x18")
    ):
        return _ZSTD_MODE
    return "r:"


def zstd_binary() -> str:
    """Prefer Bazel's zstd; fall back to PATH when run outside Bazel."""
    runfiles = Runfiles.Create() if Runfiles is not None else None
    if runfiles is not None:
        resolved = runfiles.Rlocation("zstd/zstd_cli")
        if resolved and Path(resolved).is_file():
            return resolved
    found = shutil.which("zstd")
    if found is None:
        raise FileNotFoundError("reading a zstd layer needs the zstd program on PATH")
    return found


@contextmanager
def _open_layer(layer_path: Path, layer_mode: str) -> Iterator[tarfile.TarFile]:
    if layer_mode != _ZSTD_MODE:
        with tarfile.open(layer_path, layer_mode) as tf:
            yield tf
        return
    # tarfile can't read zstd before Python 3.14, and finding a member by name
    # needs a seekable file.
    with tempfile.TemporaryFile() as plain:
        with layer_path.open("rb") as compressed:
            subprocess.run(
                [zstd_binary(), "-dcq"], stdin=compressed, stdout=plain, check=True
            )
        plain.seek(0)
        with tarfile.open(fileobj=plain, mode="r:") as tf:
            yield tf


def _remove_subtree(entries: dict[str, FsEntry], path: str, *, keep_root: bool) -> None:
    prefix = "/" if path == "/" else path + "/"
    to_delete = [
        key
        for key in entries
        if (key.startswith(prefix) and key != path) or (not keep_root and key == path)
    ]
    for key in to_delete:
        del entries[key]


def _ensure_parent_dirs(entries: dict[str, FsEntry], path: str) -> None:
    parent = posixpath.dirname(path)
    missing: list[str] = []
    while parent not in entries:
        missing.append(parent)
        if parent == "/":
            break
        parent = posixpath.dirname(parent)
    for directory in reversed(missing):
        entries[directory] = FsEntry(
            path=directory,
            kind="dir",
            mode=0o755,
            uid=0,
            gid=0,
        )


def _member_kind(member: tarfile.TarInfo) -> str | None:
    if member.isreg():
        return "file"
    if member.isdir():
        return "dir"
    if member.issym():
        return "symlink"
    if member.ischr():
        return "chr"
    if member.isblk():
        return "blk"
    if member.isfifo():
        return "fifo"
    return None


def _apply_hardlink(
    entries: dict[str, FsEntry], norm: str, existing_target: FsEntry
) -> None:
    prev = entries.get(norm)
    if prev is not None and prev.kind == "dir" and existing_target.kind != "dir":
        _remove_subtree(entries, norm, keep_root=False)
    entries[norm] = FsEntry(
        path=norm,
        kind=existing_target.kind,
        mode=existing_target.mode,
        uid=existing_target.uid,
        gid=existing_target.gid,
        linkname=existing_target.linkname,
        layer_path=existing_target.layer_path,
        layer_mode=existing_target.layer_mode,
        member_name=existing_target.member_name,
        offset_data=existing_target.offset_data,
        size=existing_target.size,
    )


def _resolve_parent_path(entries: dict[str, FsEntry], path: str) -> str:
    """Resolve symlinks in parent directory components, leaving the final basename unresolved.

    Matches containerd `applyNaive` semantics so upper-layer entries under a
    symlinked parent (for example `/bin -> usr/bin` with member `/bin/tool`)
    update `/usr/bin/tool` rather than landing beside the symlink.
    """
    norm = normalize_path(path)
    if norm == "/":
        return "/"
    parent = posixpath.dirname(norm)
    base = posixpath.basename(norm)

    parts = [p for p in parent.split("/") if p and p != "."]
    cur = "/"
    hops = 0
    while parts:
        part = parts.pop(0)
        if part == "..":
            cur = posixpath.dirname(cur)
            continue
        nxt = "/" + part if cur == "/" else cur + "/" + part
        entry = entries.get(nxt)
        if entry is not None and entry.kind == "symlink":
            hops += 1
            if hops > _MAX_SYMLINK_HOPS:
                raise ValueError(f"symlink loop while resolving parent of '{norm}'")
            target = entry.linkname
            if target.startswith("/"):
                cur = "/"
            target_parts = [p for p in target.split("/") if p and p != "."]
            parts = target_parts + parts
            continue
        cur = nxt

    return "/" + base if cur == "/" else cur + "/" + base


def replay_layers(layer_paths: list[Path]) -> dict[str, FsEntry]:
    """Replay OCI image layers in order, applying OCI whiteouts and overrides."""
    entries: dict[str, FsEntry] = {
        "/": FsEntry(path="/", kind="dir", mode=0o755, uid=0, gid=0)
    }

    for layer_path in layer_paths:
        layer_mode = _detect_tar_mode(layer_path)
        opaque_markers: list[str] = []
        explicit_whiteouts: list[str] = []
        layer_members: list[tuple[str, tarfile.TarInfo]] = []

        with _open_layer(layer_path, layer_mode) as tf:
            for member in tf:
                norm = normalize_path(member.name)
                base = posixpath.basename(norm)
                parent = posixpath.dirname(norm)
                if base == ".wh..wh..opq":
                    opaque_markers.append(norm)
                    continue
                if base.startswith(".wh."):
                    target_name = base[len(".wh.") :]
                    target = (
                        "/" + target_name
                        if parent == "/"
                        else parent + "/" + target_name
                    )
                    explicit_whiteouts.append(target)
                    continue
                layer_members.append((norm, member))

        # Per OCI image-spec, whiteouts in layer N apply only to layers < N.
        for marker in opaque_markers:
            resolved_dir = posixpath.dirname(_resolve_parent_path(entries, marker))
            _remove_subtree(entries, resolved_dir, keep_root=True)
        for target in explicit_whiteouts:
            resolved_target = _resolve_parent_path(entries, target)
            _remove_subtree(entries, resolved_target, keep_root=False)

        deferred_hardlinks: list[tuple[str, str]] = []
        for raw_norm, member in layer_members:
            norm = _resolve_parent_path(entries, raw_norm)
            if norm != "/":
                _ensure_parent_dirs(entries, norm)

            if member.islnk():
                raw_link_target = normalize_path(member.linkname)
                link_target = _resolve_parent_path(entries, raw_link_target)
                existing_target = entries.get(link_target)
                if existing_target is not None:
                    _apply_hardlink(entries, norm, existing_target)
                else:
                    deferred_hardlinks.append((norm, raw_link_target))
                continue

            kind = _member_kind(member)
            if kind is None:
                continue

            prev = entries.get(norm)
            if prev is not None and prev.kind == "dir" and kind != "dir":
                _remove_subtree(entries, norm, keep_root=False)

            entries[norm] = FsEntry(
                path=norm,
                kind=kind,
                mode=member.mode & 0o7777,
                uid=member.uid,
                gid=member.gid,
                linkname=member.linkname if kind == "symlink" else "",
                layer_path=layer_path if kind == "file" else None,
                layer_mode=layer_mode,
                member_name=member.name if kind == "file" else "",
                offset_data=member.offset_data if kind == "file" else 0,
                size=member.size if kind == "file" else 0,
            )

        while deferred_hardlinks:
            remaining: list[tuple[str, str]] = []
            progressed = False
            for norm, raw_link_target in deferred_hardlinks:
                link_target = _resolve_parent_path(entries, raw_link_target)
                existing_target = entries.get(link_target)
                if existing_target is not None:
                    _apply_hardlink(entries, norm, existing_target)
                    progressed = True
                else:
                    remaining.append((norm, raw_link_target))
            if not progressed:
                unresolved = ", ".join(
                    f"{norm} -> {target}" for norm, target in remaining
                )
                raise ValueError(
                    f"unresolved hardlink target(s) in layer '{layer_path.name}': {unresolved}"
                )
            deferred_hardlinks = remaining

    return entries


def resolve_fs_path(
    entries: dict[str, FsEntry], path: str, *, follow_final: bool = True
) -> FsEntry | None:
    """Resolve a path in the replayed container filesystem, following symlinks."""
    parts = [p for p in normalize_path(path).split("/") if p and p != "."]
    cur = "/"
    hops = 0

    while parts:
        part = parts.pop(0)
        if part == "..":
            cur = posixpath.dirname(cur)
            continue
        nxt = "/" + part if cur == "/" else cur + "/" + part
        entry = entries.get(nxt)
        if entry is None:
            return None
        if entry.kind == "symlink" and (parts or follow_final):
            hops += 1
            if hops > _MAX_SYMLINK_HOPS:
                return None
            target = entry.linkname
            if target.startswith("/"):
                cur = "/"
            target_parts = [p for p in target.split("/") if p and p != "."]
            parts = target_parts + parts
            continue
        cur = nxt

    return entries.get(cur)


def read_entry_bytes(entry: FsEntry) -> bytes:
    """Read the raw bytes of a regular file entry from its winning OCI layer."""
    if entry.kind != "file" or entry.layer_path is None:
        raise ValueError(f"cannot read file contents of non-regular entry '{entry.path}'")
    if entry.layer_mode == "r:":
        with entry.layer_path.open("rb") as fh:
            fh.seek(entry.offset_data)
            return fh.read(entry.size)
    with _open_layer(entry.layer_path, entry.layer_mode) as tf:
        extracted = tf.extractfile(entry.member_name)
        if extracted is None:
            raise ValueError(
                f"failed to extract '{entry.member_name}' from '{entry.layer_path}'"
            )
        return extracted.read()


def _match_value(actual: str, expected: str, *, is_regex: bool) -> bool:
    if is_regex:
        return re.search(expected, actual) is not None
    return actual == expected


def _parse_env(env_list: list[str] | None) -> dict[str, str]:
    env: dict[str, str] = {}
    for item in env_list or []:
        if "=" in item:
            key, val = item.split("=", 1)
            env[key] = val
        else:
            env[item] = ""
    return env


def _port_present(port: str, exposed_ports: set[str]) -> bool:
    if "/" in port:
        return port in exposed_ports
    return port in exposed_ports or f"{port}/tcp" in exposed_ports


def _verify_metadata(
    config: dict[str, Any], metadata: dict[str, Any], errors: list[str]
) -> None:
    if not isinstance(metadata, dict):
        raise ValueError("metadataTest: expected a YAML mapping")
    unknown_keys = sorted(set(metadata.keys()) - _SUPPORTED_METADATA_KEYS)
    if unknown_keys:
        raise ValueError(f"metadataTest: unsupported key(s) {unknown_keys}")

    img_cfg = config.get("config") or {}

    if "workdir" in metadata:
        actual = img_cfg.get("WorkingDir") or ""
        if actual != metadata["workdir"]:
            errors.append(
                f"metadataTest.workdir: expected {metadata['workdir']!r}, got {actual!r}"
            )

    if "user" in metadata:
        actual = img_cfg.get("User") or ""
        if actual != metadata["user"]:
            errors.append(
                f"metadataTest.user: expected {metadata['user']!r}, got {actual!r}"
            )

    if "entrypoint" in metadata:
        actual = img_cfg.get("Entrypoint") or []
        if actual != metadata["entrypoint"]:
            errors.append(
                f"metadataTest.entrypoint: expected {metadata['entrypoint']!r}, got {actual!r}"
            )

    if "cmd" in metadata:
        actual = img_cfg.get("Cmd") or []
        if actual != metadata["cmd"]:
            errors.append(
                f"metadataTest.cmd: expected {metadata['cmd']!r}, got {actual!r}"
            )

    exposed_ports = set((img_cfg.get("ExposedPorts") or {}).keys())
    for port in metadata.get("exposedPorts") or []:
        if not _port_present(str(port), exposed_ports):
            errors.append(
                f"metadataTest.exposedPorts: port {port!r} not exposed (found {sorted(exposed_ports)})"
            )
    for port in metadata.get("unexposedPorts") or []:
        if _port_present(str(port), exposed_ports):
            errors.append(
                f"metadataTest.unexposedPorts: port {port!r} unexpectedly exposed"
            )

    volumes = set((img_cfg.get("Volumes") or {}).keys())
    for vol in metadata.get("volumes") or []:
        if vol not in volumes:
            errors.append(
                f"metadataTest.volumes: volume {vol!r} not found (found {sorted(volumes)})"
            )
    for vol in metadata.get("unmountedVolumes") or []:
        if vol in volumes:
            errors.append(
                f"metadataTest.unmountedVolumes: volume {vol!r} unexpectedly mounted"
            )

    env_map = _parse_env(img_cfg.get("Env"))
    for check in metadata.get("envVars") or []:
        key = check["key"]
        expected = str(check["value"])
        is_regex = bool(check.get("isRegex", False))
        if key not in env_map:
            errors.append(f"metadataTest.envVars: missing env var {key!r}")
        elif not _match_value(env_map[key], expected, is_regex=is_regex):
            errors.append(
                f"metadataTest.envVars[{key!r}]: value {env_map[key]!r} "
                f"does not match {expected!r} (isRegex={is_regex})"
            )
    for check in metadata.get("unboundEnvVars") or []:
        key = check["key"] if isinstance(check, dict) else str(check)
        if key in env_map:
            errors.append(
                f"metadataTest.unboundEnvVars: env var {key!r} unexpectedly set to {env_map[key]!r}"
            )

    labels = img_cfg.get("Labels") or {}
    for check in metadata.get("labels") or []:
        key = check["key"]
        expected = str(check["value"])
        is_regex = bool(check.get("isRegex", False))
        if key not in labels:
            errors.append(f"metadataTest.labels: missing label {key!r}")
        elif not _match_value(str(labels[key]), expected, is_regex=is_regex):
            errors.append(
                f"metadataTest.labels[{key!r}]: value {labels[key]!r} "
                f"does not match {expected!r} (isRegex={is_regex})"
            )


def _permissions_match(entry: FsEntry, expected: str) -> bool:
    actual = entry.filemode_str()
    if actual == expected:
        return True
    # Match Go fs.FileMode.String() symlink prefix ("Lrwxrwxrwx") as well as POSIX ("lrwxrwxrwx").
    if entry.kind == "symlink" and expected.startswith("L"):
        return ("L" + actual[1:]) == expected
    return False


def _is_executable_by(mode: int, scope: str) -> bool:
    masks = {
        "owner": stat.S_IXUSR,
        "group": stat.S_IXGRP,
        "other": stat.S_IXOTH,
        "any": stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH,
    }
    mask = masks.get(scope)
    if mask is None:
        raise ValueError(f"unsupported isExecutableBy value: {scope!r}")
    return bool(mode & mask)


def _verify_file_existence(
    entries: dict[str, FsEntry], tests: list[dict[str, Any]], errors: list[str]
) -> None:
    for test in tests:
        name = test.get("name") or test["path"]
        path = test["path"]
        should_exist = bool(test.get("shouldExist", True))
        expected_perms = test.get("permissions")
        follow_final = not (
            isinstance(expected_perms, str) and expected_perms[:1] in ("L", "l")
        )
        entry = resolve_fs_path(entries, path, follow_final=follow_final)

        if should_exist and entry is None:
            errors.append(
                f"fileExistenceTests[{name!r}]: expected {path!r} to exist, but it was not found"
            )
            continue
        if not should_exist and entry is not None:
            errors.append(
                f"fileExistenceTests[{name!r}]: expected {path!r} not to exist, but it was found"
            )
            continue
        if not should_exist or entry is None:
            continue

        if expected_perms is not None and not _permissions_match(entry, expected_perms):
            errors.append(
                f"fileExistenceTests[{name!r}]: {path!r} permissions "
                f"expected {expected_perms!r}, got {entry.filemode_str()!r}"
            )
        if "uid" in test and entry.uid != int(test["uid"]):
            errors.append(
                f"fileExistenceTests[{name!r}]: {path!r} uid expected {test['uid']}, got {entry.uid}"
            )
        if "gid" in test and entry.gid != int(test["gid"]):
            errors.append(
                f"fileExistenceTests[{name!r}]: {path!r} gid expected {test['gid']}, got {entry.gid}"
            )
        if "isExecutableBy" in test and not _is_executable_by(
            entry.mode, str(test["isExecutableBy"])
        ):
            errors.append(
                f"fileExistenceTests[{name!r}]: {path!r} is not executable by {test['isExecutableBy']!r} "
                f"(mode {entry.filemode_str()!r})"
            )


def _verify_file_contents(
    entries: dict[str, FsEntry], tests: list[dict[str, Any]], errors: list[str]
) -> None:
    content_cache: dict[str, str] = {}
    for test in tests:
        name = test.get("name") or test["path"]
        path = test["path"]
        entry = resolve_fs_path(entries, path, follow_final=True)
        if entry is None:
            errors.append(
                f"fileContentTests[{name!r}]: file {path!r} does not exist"
            )
            continue
        if entry.kind != "file":
            errors.append(
                f"fileContentTests[{name!r}]: {path!r} is {entry.kind}, expected regular file"
            )
            continue

        if entry.path not in content_cache:
            content_cache[entry.path] = read_entry_bytes(entry).decode(
                "utf-8", errors="replace"
            )
        text = content_cache[entry.path]

        for pattern in test.get("expectedContents") or []:
            if re.search(pattern, text) is None:
                errors.append(
                    f"fileContentTests[{name!r}]: {path!r} did not match expected regex {pattern!r}"
                )
        for pattern in test.get("excludedContents") or []:
            if re.search(pattern, text) is not None:
                errors.append(
                    f"fileContentTests[{name!r}]: {path!r} matched excluded regex {pattern!r}"
                )


def verify_oci_image(
    image_dir: Path,
    config_paths: list[Path],
    platform: str | None = None,
) -> list[str]:
    """Verify an OCI layout directory against one or more YAML spec files.

    Returns a list of error strings (empty on success).
    """
    specs: list[dict[str, Any]] = []
    for cfg_path in config_paths:
        raw = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError(f"{cfg_path}: expected top-level YAML mapping")
        schema = str(raw.get("schemaVersion", ""))
        if schema != "2.0.0":
            raise ValueError(
                f"{cfg_path}: unsupported schemaVersion {schema!r} (expected '2.0.0')"
            )
        unknown_keys = sorted(set(raw.keys()) - _SUPPORTED_TOP_LEVEL_KEYS)
        if unknown_keys:
            raise ValueError(
                f"{cfg_path}: unsupported spec section(s) {unknown_keys}; "
                "use container_structure_test for commandTests or other runtime checks"
            )
        specs.append(raw)

    config, layers = load_oci_image(image_dir, platform=platform)
    errors: list[str] = []

    if platform is not None:
        want_os, want_arch, want_variant = _parse_platform(platform)
        actual_os = config.get("os")
        actual_arch = config.get("architecture")
        if actual_os != want_os or actual_arch != want_arch:
            errors.append(
                f"platform: expected {want_os}/{want_arch}, got {actual_os}/{actual_arch}"
            )
        if want_variant is not None and config.get("variant") != want_variant:
            errors.append(
                f"platform variant: expected {want_variant!r}, got {config.get('variant')!r}"
            )

    needs_fs = any(
        spec.get("fileExistenceTests") or spec.get("fileContentTests")
        for spec in specs
    )
    entries = replay_layers(layers) if needs_fs else {}

    for spec in specs:
        if spec.get("metadataTest"):
            _verify_metadata(config, spec["metadataTest"], errors)
        if spec.get("fileExistenceTests"):
            _verify_file_existence(entries, spec["fileExistenceTests"], errors)
        if spec.get("fileContentTests"):
            _verify_file_contents(entries, spec["fileContentTests"], errors)

    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--image",
        required=True,
        help="Path or Bazel rlocationpath to an OCI image layout directory.",
    )
    parser.add_argument(
        "--config",
        dest="configs",
        action="append",
        default=[],
        help="Path or Bazel rlocationpath to a YAML structure-test spec (repeatable).",
    )
    parser.add_argument(
        "--configs",
        dest="extra_configs",
        nargs="+",
        default=[],
        help="One or more YAML structure-test spec paths/rlocationpaths.",
    )
    parser.add_argument(
        "--platform",
        default=None,
        help="Expected OCI image platform (e.g. linux/amd64, linux/arm64).",
    )
    args = parser.parse_args(argv)

    raw_configs = list(args.configs) + list(args.extra_configs)
    if not raw_configs:
        parser.error("at least one --config or --configs path is required")

    image_dir = resolve_runfile(args.image, expect_dir=True)
    config_paths = [resolve_runfile(cfg) for cfg in raw_configs]

    errors = verify_oci_image(image_dir, config_paths, platform=args.platform)
    if errors:
        print(
            f"FAILED OCI layout verification for {image_dir} ({len(errors)} error(s)):",
            file=sys.stderr,
        )
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print(
        f"Verified OCI layout {image_dir.name} against {len(config_paths)} spec file(s)."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
