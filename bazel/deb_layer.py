#!/usr/bin/env python3
"""Build an OCI tar layer that unpacks Debian packages onto a base image.

The layer holds what `dpkg --unpack` writes for packages that are not yet
installed in the base: each package's data.tar payload, filtered by the
base's dpkg.cfg.d and dpkg.cfg path-exclude and path-include rules, with paths
under the base's directory symlinks (such as /lib -> usr/lib) written through
them, and without the metadata of directories that already exist. It also
writes what dpkg keeps under /var/lib/dpkg/info for each package (the .list of
every payload path, including filtered ones, plus the control members such as
md5sums and maintainer scripts), and with --status-out a tar holding only the
listed packages' /var/lib/dpkg/status records, in dpkg's field order, for
merge_dpkg_status. It runs no maintainer scripts.

The package list must be exact: the tool fails if a package is already
installed in the base, or if a Depends or Pre-Depends of a listed package is
met neither by the base nor by the list.

Usage:
    deb_layer.py --base-oci-dir DIR --out layer.tar \
        [--status-out status.tar] \
        --deb CONTROL_TAR DATA_TAR [--deb CONTROL_TAR DATA_TAR ...]
"""

from __future__ import annotations

import argparse
import copy
import fnmatch
import hashlib
import io
import posixpath
import re
import tarfile
from pathlib import Path

try:
    from verify_oci_image import (
        FsEntry,
        _resolve_parent_path,
        load_oci_image,
        normalize_path,
        read_entry_bytes,
        replay_layers,
    )
except ImportError:  # pragma: no cover - standalone pytest from the repo root
    from bazel.verify_oci_image import (
        FsEntry,
        _resolve_parent_path,
        load_oci_image,
        normalize_path,
        read_entry_bytes,
        replay_layers,
    )

_DPKG_CFG_DIR = "/etc/dpkg/dpkg.cfg.d/"
_DPKG_CFG = "/etc/dpkg/dpkg.cfg"
_DPKG_STATUS = "/var/lib/dpkg/status"
_NO_FILE = FsEntry("", "", 0, 0, 0)
_KINDS = {
    tarfile.DIRTYPE: "dir",
    tarfile.SYMTYPE: "symlink",
    tarfile.CHRTYPE: "chr",
    tarfile.BLKTYPE: "blk",
    tarfile.FIFOTYPE: "fifo",
}
_DPKG_INFO = "/var/lib/dpkg/info/"
# lib/dpkg/parse.c field order; dpkg writes other fields after these, in the
# order the control file lists them.
_STATUS_FIELDS = (
    *("Package", "Essential", "Protected", "Status", "Priority", "Section"),
    *("Installed-Size", "Origin", "Maintainer", "Bugs", "Architecture"),
    *("Multi-Arch", "Source", "Version", "Config-Version", "Replaces"),
    *("Provides", "Depends", "Pre-Depends", "Recommends", "Suggests", "Breaks"),
    *("Conflicts", "Enhances", "Conffiles", "Description", "Triggers-Pending"),
    "Triggers-Awaited",
)


def parse_paragraphs(text: str) -> list[dict[str, str]]:
    """Parse deb822 paragraphs, joining continuation lines."""
    result = []
    for block in re.split(r"\n\s*\n", text.strip("\n")):
        fields: dict[str, str] = {}
        key = None
        for line in block.splitlines():
            if line[:1] in (" ", "\t") and key:
                fields[key] += "\n" + line
            elif ":" in line:
                key, value = line.split(":", 1)
                fields[key] = value.strip()
        if fields:
            result.append(fields)
    return result


def _order(c: str) -> int:
    if c == "~":
        return -1
    if c.isalpha():
        return ord(c)
    return ord(c) + 256


def _compare_part(a: str, b: str) -> int:
    while a or b:
        a_text = re.match(r"[^0-9]*", a).group()
        b_text = re.match(r"[^0-9]*", b).group()
        for i in range(max(len(a_text), len(b_text))):
            ac = _order(a_text[i]) if i < len(a_text) else 0
            bc = _order(b_text[i]) if i < len(b_text) else 0
            if ac != bc:
                return ac - bc
        a, b = a[len(a_text) :], b[len(b_text) :]
        a_num = re.match(r"[0-9]*", a).group()
        b_num = re.match(r"[0-9]*", b).group()
        if int(a_num or 0) != int(b_num or 0):
            return int(a_num or 0) - int(b_num or 0)
        a, b = a[len(a_num) :], b[len(b_num) :]
    return 0


def compare_versions(a: str, b: str) -> int:
    """Compare two Debian versions like `dpkg --compare-versions`."""

    def split(v: str) -> tuple[int, str, str]:
        # Like lib/dpkg/parsehelp.c: the epoch ends at the first colon and
        # the revision starts after the last hyphen.
        epoch, _, rest = v.partition(":") if ":" in v else ("0", "", v)
        upstream, _, revision = rest.rpartition("-") if "-" in rest else (rest, "", "")
        return int(epoch), upstream, revision

    (ae, au, ar), (be, bu, br) = split(a), split(b)
    return (ae - be) or _compare_part(au, bu) or _compare_part(ar, br)


_OPS = {
    "<<": lambda c: c < 0,
    "<=": lambda c: c <= 0,
    "=": lambda c: c == 0,
    ">=": lambda c: c >= 0,
    ">>": lambda c: c > 0,
    # Obsolete spellings dpkg still reads: "<" is "<=" and ">" is ">=".
    "<": lambda c: c <= 0,
    ">": lambda c: c >= 0,
}
# Binary package relations, as lib/dpkg/fields.c reads them. Architecture
# restriction lists ([amd64]) and build profiles (<!nocheck>) belong to
# source packages only, so they do not parse and the tool fails.
_PROVIDES = re.compile(
    r"\s*([^\s:(]+)(?::([^\s(]+))?\s*(?:\(\s*=\s*([^)\s]+)\s*\))?\s*"
)
_RELATION = re.compile(
    r"\s*([^\s:(]+)(?::([^\s(]+))?\s*"
    r"(?:\(\s*(<<|<=|<|=|>=|>>|>)\s*([^)\s]+)\s*\))?\s*"
)


def _parse(pattern: re.Pattern, package: str, text: str) -> tuple:
    m = pattern.fullmatch(text)
    if m is None:
        raise SystemExit(f"deb_layer: {package}: cannot parse relation {text!r}")
    return m.groups()


_NATIVE_ARCH = "amd64"


def _arch_satisfied(
    arch: str, multi_arch: str, dep_arch: str | None, depender_arch: str
) -> bool:
    """lib/dpkg/depcon.c deparchsatisfied, for one native architecture."""
    if dep_arch is None and multi_arch == "foreign":
        return True
    if dep_arch == "any":
        if multi_arch == "allowed":
            return True
    elif dep_arch is None:
        dep_arch = depender_arch
    native = {"all": _NATIVE_ARCH, "": _NATIVE_ARCH}
    return native.get(dep_arch, dep_arch) == native.get(arch, arch)


def unmet_dependencies(
    installed: list[dict[str, str]], packages: list[dict[str, str]]
) -> list[str]:
    """Return the Depends/Pre-Depends of `packages` that nothing provides.

    `installed` holds the base's installed status paragraphs. Each candidate,
    real or virtual, is (version or None, Architecture, Multi-Arch).
    """
    candidates: dict[str, list[tuple[str | None, str, str]]] = {}
    # deb822 field names are case-insensitive.
    installed = [{k.lower(): v for k, v in f.items()} for f in installed]
    packages = [{k.lower(): v for k, v in f.items()} for f in packages]
    for fields in [*installed, *packages]:
        arch, multi_arch = fields.get("architecture", ""), fields.get("multi-arch", "")
        candidates.setdefault(fields["package"], []).append(
            (fields["version"], arch, multi_arch)
        )
        for item in filter(None, fields.get("provides", "").split(",")):
            name, qualifier, version = _parse(_PROVIDES, fields["package"], item)
            candidates.setdefault(name, []).append(
                (version, qualifier or arch, multi_arch)
            )
    unmet = []
    for fields in packages:
        depender_arch = fields.get("architecture", "")
        relations = ", ".join(
            filter(None, (fields.get("pre-depends"), fields.get("depends")))
        )
        for group in filter(None, (g.strip() for g in relations.split(","))):
            # Parse the whole group first, so syntax errors never depend on
            # which alternative happens to be installed.
            alternatives = [
                _parse(_RELATION, fields["package"], alternative)
                for alternative in group.split("|")
            ]
            if not any(
                _arch_satisfied(arch, multi_arch, dep_arch, depender_arch)
                and (
                    op is None
                    or (v is not None and _OPS[op](compare_versions(v, version)))
                )
                for name, dep_arch, op, version in alternatives
                for v, arch, multi_arch in candidates.get(name, [])
            ):
                unmet.append(f"{fields['package']}: {group}")
    return unmet


def _config_value(line: str) -> tuple[str, str | None]:
    """Split a dpkg config line like lib/dpkg/options.c does."""
    name = re.match(r"[A-Za-z0-9-]*", line).group()
    rest = line[len(name) :]
    if not rest:
        return name, None
    # One separator character, then an optional "=", then spaces.
    rest = rest[1:]
    rest = rest.removeprefix("=").lstrip(" \t\n\v\f\r")
    if rest[:1] in ("'", '"'):
        if len(rest) < 2 or rest[-1] != rest[0]:
            raise SystemExit(f"deb_layer: unbalanced quotes in {line!r}")
        rest = rest[1:-1]
    return name, rest


def dpkg_filters(entries) -> list[tuple[bool, str]]:
    """Return (include, pattern) rules from the base's dpkg config, in dpkg order.

    dpkg reads /etc/dpkg/dpkg.cfg.d/* (names of [A-Za-z0-9_-] only, sorted)
    and then /etc/dpkg/dpkg.cfg.
    """
    files = sorted(
        p
        for p in entries
        if p.startswith(_DPKG_CFG_DIR)
        and re.fullmatch(r"[A-Za-z0-9_-]+", p[len(_DPKG_CFG_DIR) :])
    )
    rules = []
    for path in [*files, _DPKG_CFG]:
        if path not in entries or entries[path].kind != "file":
            continue
        for line in read_entry_bytes(entries[path]).decode().splitlines():
            line = line.rstrip(" \t\n\v\f\r")
            if not line or line.startswith("#"):
                continue
            name, value = _config_value(line)
            if name in ("path-exclude", "path-include") and value is not None:
                rules.append((name == "path-include", value))
    return rules


def filtered_out(
    path: str, member: tarfile.TarInfo, rules: list[tuple[bool, str]]
) -> bool:
    """Apply dpkg's filter_should_skip: last match wins, with parent re-inclusion."""
    skip = False
    for include, pattern in rules:
        if fnmatch.fnmatchcase(path, pattern):
            skip = not include
    if skip and (member.isdir() or member.issym()):
        # dpkg keeps directories and symlinks that lead to included paths.
        for include, pattern in rules:
            prefix = re.split(r"[*?\[\\]", pattern, maxsplit=1)[0].rstrip("/")
            if include and path.startswith(prefix):
                return False
    return skip


def parse_conffiles(text: str) -> list[tuple[str, bool]]:
    """Return (path, remove-on-upgrade) per line, like dpkg's deb_parse_conffiles."""
    if text and not text.endswith("\n"):
        raise SystemExit("deb_layer: conffiles is missing its final newline")
    result = []
    for line in text.split("\n"):
        line = line.rstrip(" \t\n\v\f\r")
        if not line:
            continue
        remove = False
        if not line.startswith("/"):
            flag, _, line = line.partition(" ")
            if flag != "remove-on-upgrade" or not line.startswith("/"):
                raise SystemExit(f"deb_layer: bad conffiles line {flag} {line}")
            remove = True
        result.append((line, remove))
    return result


def status_record(
    control: dict[str, str], conffiles: list[tuple[str, str, bool]]
) -> str:
    """Render the dpkg status record of an installed package.

    A configured conffile carries its payload's md5. A remove-on-upgrade one
    keeps dpkg's "newconffile" placeholder, because configure skips it.
    """
    fields = dict(control, Status="install ok installed")
    if conffiles:
        fields["Conffiles"] = "".join(
            f"\n {p} {md5}" + (" remove-on-upgrade" if remove else "")
            for p, md5, remove in conffiles
        )
    known = [k for k in _STATUS_FIELDS if k in fields]
    names = known + [k for k in control if k not in _STATUS_FIELDS]
    return "".join(
        f"{k}:{fields[k]}\n" if fields[k].startswith("\n") else f"{k}: {fields[k]}\n"
        for k in names
    )


def _add_bytes(dst: tarfile.TarFile, path: str, data: bytes, mode: int, mtime: int):
    info = tarfile.TarInfo(path.lstrip("/"))
    info.mode, info.mtime, info.size = mode, mtime, len(data)
    info.uname = info.gname = "root"
    dst.addfile(info, io.BytesIO(data))


def _control_member(tf: tarfile.TarFile, member: tarfile.TarInfo) -> tarfile.TarInfo:
    """Return `member` with the mode and mtime of the file it links to.

    dpkg-deb may store a maintainer script as a hardlink or symlink to another
    control member. The info database holds each one as a regular file, so a
    link is written with its target's contents (read through `extractfile`),
    mode and mtime.
    """
    if not (member.islnk() or member.issym()):
        return member
    # tarfile resolves links the same way inside extractfile().
    target = tf._find_link_target(member)
    resolved = copy.copy(member)
    resolved.type, resolved.mode, resolved.mtime = (
        tarfile.REGTYPE,
        target.mode,
        target.mtime,
    )
    return resolved


def build_layer(
    base_oci_dir: Path,
    debs: list[tuple[Path, Path]],
    out: Path,
    status_out: Path | None = None,
) -> None:
    _, layers = load_oci_image(base_oci_dir, "linux/amd64")
    entries = replay_layers(layers)
    status = parse_paragraphs(read_entry_bytes(entries[_DPKG_STATUS]).decode())
    installed = [f for f in status if f.get("Status", "").endswith(" installed")]
    controls, members = [], []
    for control_tar, _ in debs:
        with tarfile.open(control_tar) as tf:
            control = tf.extractfile("./control").read().decode()
            members.append(
                [
                    (_control_member(tf, m), tf.extractfile(m).read())
                    for m in tf.getmembers()
                    if (m.isfile() or m.islnk() or m.issym()) and m.name != "./control"
                ]
            )
        controls.append(parse_paragraphs(control)[0])
    listed = {c["Package"]: c["Version"] for c in controls}
    installed_names = {f["Package"] for f in installed}
    errors = [
        f"{name}: already installed in the base"
        for name in listed
        if name in installed_names
    ]
    errors += unmet_dependencies(installed, controls)
    if errors:
        raise SystemExit(
            "deb_layer: package list does not match the base:\n  " + "\n  ".join(errors)
        )

    rules = dpkg_filters(entries)
    # The base plus what this layer has written so far, so later members
    # resolve through earlier symlinks and collide with earlier entries.
    view = dict(entries)
    records = []
    with tarfile.open(out, "w", format=tarfile.GNU_FORMAT) as dst:
        for control, control_members, (_, data_tar) in zip(controls, members, debs):
            listed_paths, md5 = [], {}
            control_files = {m.name: d for m, d in control_members}
            conffile_lines = parse_conffiles(
                control_files.get("./conffiles", b"").decode()
            )
            conffile_paths = {p for p, remove in conffile_lines if not remove}
            with tarfile.open(data_tar) as src:
                for member in src:
                    path = normalize_path(member.name)
                    listed_paths.append("/." if path == "/" else path)
                    if member.isfile() and path in conffile_paths:
                        md5[path] = hashlib.md5(
                            src.extractfile(member).read(), usedforsecurity=False
                        ).hexdigest()
                    if path == "/" or filtered_out(path, member, rules):
                        continue
                    path = _resolve_parent_path(view, path)
                    existing = view.get(path)
                    parent = view.get(posixpath.dirname(path))
                    if parent is not None and parent.kind != "dir":
                        raise SystemExit(f"deb_layer: {path} is under a non-directory")
                    if member.isdir() and existing is not None:
                        # Like dpkg, keep a directory, or a symlink that leads
                        # to one; anything else is a collision.
                        if existing.kind == "symlink":
                            target = _resolve_parent_path(view, path + "/x")
                            existing = view.get(posixpath.dirname(target))
                        if existing is not None and existing.kind == "dir":
                            continue
                        raise SystemExit(f"deb_layer: {path} is already provided")
                    if existing is not None:
                        raise SystemExit(f"deb_layer: {path} is already provided")
                    if member.islnk():
                        # A hard link needs a regular file this layer wrote.
                        link = _resolve_parent_path(
                            view, normalize_path(member.linkname)
                        )
                        if link in entries or view.get(link, _NO_FILE).kind != "file":
                            raise SystemExit(
                                f"deb_layer: {path} links to {link}, not a file in the layer"
                            )
                    view[path] = FsEntry(
                        path,
                        _KINDS.get(member.type, "file"),
                        member.mode,
                        member.uid,
                        member.gid,
                        member.linkname if member.issym() else "",
                    )
                    info = tarfile.TarInfo(path.lstrip("/"))
                    info.type, info.mode, info.mtime = (
                        member.type,
                        member.mode,
                        member.mtime,
                    )
                    info.uid, info.gid = member.uid, member.gid
                    info.uname, info.gname = member.uname, member.gname
                    if member.islnk():
                        info.linkname = link.lstrip("/")
                    elif member.issym():
                        info.linkname = member.linkname
                    if member.isfile():
                        info.size = member.size
                        dst.addfile(info, src.extractfile(member))
                    else:
                        dst.addfile(info)
            name = control["Package"]
            if control.get("Multi-Arch") == "same":
                name += ":" + control["Architecture"]
            info_dir = _resolve_parent_path(entries, _DPKG_INFO + name)
            mtime = max((m.mtime for m, _ in control_members), default=0)
            list_bytes = "".join(p + "\n" for p in listed_paths).encode()
            _add_bytes(dst, info_dir + ".list", list_bytes, 0o644, mtime)
            for member, data in control_members:
                suffix = member.name.removeprefix("./")
                _add_bytes(dst, f"{info_dir}.{suffix}", data, member.mode, member.mtime)
            missing = sorted(conffile_paths - md5.keys())
            if missing:
                raise SystemExit(f"deb_layer: conffiles not in the payload: {missing}")
            conffiles = [
                (p, "newconffile" if remove else md5[p], remove)
                for p, remove in conffile_lines
            ]
            records.append((control["Package"], status_record(control, conffiles)))
    if status_out is not None:
        status = "".join(r + "\n" for _, r in sorted(records)).encode()
        with tarfile.open(status_out, "w", format=tarfile.GNU_FORMAT) as dst:
            _add_bytes(dst, _DPKG_STATUS, status, 0o644, 0)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-oci-dir", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--status-out", type=Path)
    parser.add_argument(
        "--deb",
        nargs=2,
        action="append",
        type=Path,
        required=True,
        metavar=("CONTROL", "DATA"),
    )
    args = parser.parse_args(argv)
    build_layer(args.base_oci_dir, args.deb, args.out, args.status_out)


if __name__ == "__main__":
    main()
