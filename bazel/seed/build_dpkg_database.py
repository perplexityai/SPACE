"""Write the dpkg database for packages unpacked without dpkg.

perplexity_rules_distroless unpacks .deb payloads directly, so the seed gets
every resolved package's files but not the records dpkg would keep. Its
`dpkg_status` has a `status` record per package but no `info/` files, which
dpkg needs to upgrade or remove a package cleanly. This tool
writes `/var/lib/dpkg` from the same .deb files the seed unpacks: one `status`
record per package, plus the `info/` file lists, checksums, conffiles, and
maintainer scripts dpkg reads when the package is later upgraded or removed,
and the file trigger interests. It does not run maintainer scripts.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import io
import re
import subprocess
import tarfile
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

DPKG_ROOT = "var/lib/dpkg"
INFO_ROOT = f"{DPKG_ROOT}/info"
TRIGGERS_ROOT = f"{DPKG_ROOT}/triggers"

# dpkg's database layout with architecture-qualified names for Multi-Arch:
# same packages. Without this marker dpkg treats info/ as the legacy layout.
INFO_FORMAT = b"1\n"

_AR_MAGIC = b"!<arch>\n"
_AR_HEADER_SIZE = 60
_ZSTD_MAGIC = b"\x28\xb5\x2f\xfd"
_PACKAGE_NAME = re.compile(r"[a-z0-9][a-z0-9+.-]*\Z")
_ARCHITECTURE = re.compile(r"[a-z0-9][a-z0-9-]*\Z")
_CONTROL_MEMBER = re.compile(r"[A-Za-z0-9][A-Za-z0-9+_.-]*\Z")
_EXPLICIT_TRIGGER = re.compile(r"[A-Za-z0-9][A-Za-z0-9+_.:-]*\Z")
# systemd escapes hyphens inside unit names as a literal `\x2d`
# (system-systemd\x2dcryptsetup.slice). Other backslashes are rejected.
_ESCAPED_UNIT_HYPHEN = re.compile(r"(?<=[A-Za-z0-9_])\\x2d(?=[A-Za-z0-9_])")

# Database files under triggers/ that an explicit trigger name must not replace.
_RESERVED_TRIGGER_FILES = frozenset({"File", "Lock", "Unincorp"})

# dpkg derives these from the package itself, not from control.tar members.
_DERIVED_CONTROL_MEMBERS = frozenset({"control", "md5sums"})


@dataclass(frozen=True)
class Package:
    name: str
    architecture: str
    database_name: str
    record: str
    members: dict[str, tuple[bytes, int]]
    paths: tuple[str, ...]
    checksums: dict[str, str]


def _member_path(raw_name: str) -> str:
    if (
        not raw_name
        or "\x00" in raw_name
        or raw_name.startswith("/")
        or "\\" in _ESCAPED_UNIT_HYPHEN.sub("-", raw_name)
    ):
        raise ValueError(f"unsafe archive member path: {raw_name!r}")
    name = raw_name
    while name.startswith("./"):
        name = name[2:]
    name = name.rstrip("/")
    if name in ("", "."):
        return ""
    if any(part in ("", ".", "..") for part in name.split("/")):
        raise ValueError(f"unsafe archive member path: {raw_name!r}")
    return name


def _absolute_path(raw_path: str) -> str:
    if not raw_path.startswith("/"):
        raise ValueError(f"expected an absolute path: {raw_path!r}")
    path = _member_path(raw_path.removeprefix("/"))
    if not path:
        raise ValueError(f"expected a non-root path: {raw_path!r}")
    return path


def _read_deb(path: Path) -> tuple[bytes, bytes]:
    """Return the control and data archives of a .deb, an ar archive of both."""
    content = path.read_bytes()
    if not content.startswith(_AR_MAGIC):
        raise ValueError(f"not a Debian package: {path}")
    archives: dict[str, bytes] = {}
    offset = len(_AR_MAGIC)
    while offset < len(content):
        header = content[offset : offset + _AR_HEADER_SIZE]
        if len(header) != _AR_HEADER_SIZE or not header.endswith(b"`\n"):
            raise ValueError(f"invalid ar header: {path}")
        name = header[:16].decode("ascii").rstrip().removesuffix("/")
        size = int(header[48:58])
        if size < 0:
            raise ValueError(f"invalid ar member size: {path}")
        offset += _AR_HEADER_SIZE
        if offset + size > len(content):
            raise ValueError(f"truncated ar member {name}: {path}")
        kind = name.partition(".tar")[0]
        if kind in ("control", "data"):
            if kind in archives:
                raise ValueError(f"duplicate {kind} archive: {path}")
            archives[kind] = content[offset : offset + size]
        # ar pads members to an even size.
        offset += size + size % 2
    if len(archives) != 2:
        raise ValueError(f"expected a control and a data archive: {path}")
    return archives["control"], archives["data"]


@contextlib.contextmanager
def _open_archive(content: bytes, zstd: Path | None) -> Iterator[tarfile.TarFile]:
    if content.startswith(_ZSTD_MAGIC):
        if zstd is None:
            raise ValueError("package is zstd-compressed; pass --zstd")
        # Python 3.11 has no zstd module, so decompress with the hermetic CLI.
        content = subprocess.run(
            [str(zstd), "--decompress", "--stdout"],
            check=True,
            input=content,
            stdout=subprocess.PIPE,
        ).stdout
    with tarfile.open(fileobj=io.BytesIO(content), mode="r:*") as archive:
        yield archive


def _read_regular(archive: tarfile.TarFile, member: tarfile.TarInfo) -> bytes:
    if not member.isfile():
        raise ValueError(f"expected a regular archive member: {member.name!r}")
    stream = archive.extractfile(member)
    assert stream is not None
    return stream.read()


def _fields(paragraph: str) -> list[tuple[str, list[str]]]:
    fields: list[tuple[str, list[str]]] = []
    for line in paragraph.splitlines():
        if line[:1].isspace():
            if not fields:
                raise ValueError("control paragraph starts with a continuation line")
            fields[-1][1].append(line)
            continue
        name, separator, _ = line.partition(":")
        if not separator or not name:
            raise ValueError(f"invalid control field: {line!r}")
        fields.append((name, [line]))
    return fields


def _field(fields: Sequence[tuple[str, list[str]]], name: str, *, required: bool = True) -> str:
    values = [lines[0].partition(":")[2].strip() for field, lines in fields if field == name]
    if len(values) > 1 or (required and (not values or not values[0])):
        raise ValueError(f"expected exactly one non-empty {name} field")
    return values[0] if values else ""


def _read_control(content: bytes, zstd: Path | None) -> tuple[str, dict[str, tuple[bytes, int]]]:
    members: dict[str, tuple[bytes, int]] = {}
    with _open_archive(content, zstd) as archive:
        for member in archive:
            name = _member_path(member.name)
            if not name:
                continue
            if "/" in name or not _CONTROL_MEMBER.fullmatch(name):
                raise ValueError(f"unsafe control member name: {member.name!r}")
            if name in members:
                raise ValueError(f"duplicate control member: {name}")
            members[name] = (_read_regular(archive, member), member.mode & 0o7777)
    if "control" not in members:
        raise ValueError("package has no control file")
    paragraph = members["control"][0].decode("utf-8").strip("\n")
    if not paragraph or "\n\n" in paragraph:
        raise ValueError("expected one control paragraph")
    return paragraph, members


def _read_payload(data: bytes, zstd: Path | None) -> tuple[tuple[str, ...], dict[str, str]]:
    paths = {"/."}
    checksums: dict[str, str] = {}
    hardlinks: dict[str, str] = {}
    with _open_archive(data, zstd) as archive:
        for member in archive:
            name = _member_path(member.name)
            if not name:
                continue
            if (name == DPKG_ROOT or name.startswith(DPKG_ROOT + "/")) and not member.isdir():
                raise ValueError(f"package payload writes dpkg state: {member.name!r}")
            paths.add("/" + name)
            if member.isfile():
                content = _read_regular(archive, member)
                checksums[name] = hashlib.md5(content, usedforsecurity=False).hexdigest()
            elif member.islnk():
                hardlinks[name] = _member_path(member.linkname)
    for name, target in hardlinks.items():
        seen = {name}
        while target in hardlinks and target not in seen:
            seen.add(target)
            target = hardlinks[target]
        if target not in checksums:
            raise ValueError(f"hard link {name} has no regular target {target}")
        checksums[name] = checksums[target]
    return tuple(sorted(paths)), checksums


def read_package(deb: Path, *, zstd: Path | None = None) -> Package:
    control, data = _read_deb(deb)
    try:
        record, members = _read_control(control, zstd)
    except ValueError as error:
        raise ValueError(f"{deb}: {error}") from error
    fields = _fields(record)
    name = _field(fields, "Package")
    architecture = _field(fields, "Architecture")
    _field(fields, "Version")
    if not _PACKAGE_NAME.fullmatch(name):
        raise ValueError(f"unsafe Debian package name: {name!r}")
    if not _ARCHITECTURE.fullmatch(architecture):
        raise ValueError(f"unsafe Debian architecture: {architecture!r}")
    multi_arch = _field(fields, "Multi-Arch", required=False)
    try:
        paths, checksums = _read_payload(data, zstd)
    except ValueError as error:
        raise ValueError(f"{name}: {error}") from error
    return Package(
        name=name,
        architecture=architecture,
        database_name=f"{name}:{architecture}" if multi_arch == "same" else name,
        record=record,
        members=members,
        paths=paths,
        checksums=checksums,
    )


def _conffiles(package: Package) -> tuple[set[str], list[str]]:
    member = package.members.get("conffiles")
    if member is None:
        return set(), []
    paths: set[str] = set()
    status_lines: list[str] = []
    for line in member[0].decode("utf-8").splitlines():
        words = line.split()
        if not words:
            continue
        if len(words) == 2 and words[0] == "remove-on-upgrade":
            path = _absolute_path(words[1])
            if path in package.checksums:
                raise ValueError(
                    f"{package.name}: remove-on-upgrade conffile is in the payload: {words[1]}"
                )
            paths.add(path)
            status_lines.append(f" {words[1]} newconffile remove-on-upgrade")
            continue
        if len(words) != 1:
            raise ValueError(f"{package.name}: invalid conffile entry: {line!r}")
        path = _absolute_path(words[0])
        checksum = package.checksums.get(path)
        if checksum is None:
            raise ValueError(f"{package.name}: conffile is not a regular payload file: {words[0]}")
        paths.add(path)
        status_lines.append(f" {words[0]} {checksum}")
    return paths, status_lines


def _status_record(package: Package, conffiles: Sequence[str]) -> str:
    lines: list[str] = []
    for field, field_lines in _fields(package.record):
        if field in ("Status", "Conffiles"):
            continue
        # dpkg writes Conffiles just before Description.
        if field == "Description" and conffiles:
            lines.extend(["Conffiles:", *conffiles])
            conffiles = ()
        lines.extend(field_lines)
        if field == "Package":
            lines.append("Status: install ok installed")
    if conffiles:
        lines.extend(["Conffiles:", *conffiles])
    return "\n".join(lines)


def _trigger_files(info: dict[str, bytes]) -> dict[str, bytes]:
    file_interests: set[str] = set()
    explicit_interests: dict[str, set[str]] = {}
    for path, content in info.items():
        if not path.endswith(".triggers"):
            continue
        database_name = PurePosixPath(path).name.removesuffix(".triggers")
        for line in content.decode("utf-8").splitlines():
            words = line.split("#", 1)[0].split()
            if len(words) != 2 or words[0] not in (
                "interest",
                "interest-await",
                "interest-noawait",
            ):
                continue
            directive, trigger = words
            registrant = database_name + ("/noawait" if directive == "interest-noawait" else "")
            if trigger.startswith("/"):
                _absolute_path(trigger)
                file_interests.add(f"{trigger} {registrant}")
            elif _EXPLICIT_TRIGGER.fullmatch(trigger) and trigger not in _RESERVED_TRIGGER_FILES:
                explicit_interests.setdefault(trigger, set()).add(registrant)
            else:
                raise ValueError(f"unsafe trigger name: {trigger!r}")
    files = {
        f"{TRIGGERS_ROOT}/File": "".join(f"{line}\n" for line in sorted(file_interests)).encode(),
        f"{TRIGGERS_ROOT}/Lock": b"",
        f"{TRIGGERS_ROOT}/Unincorp": b"",
    }
    for trigger, registrants in explicit_interests.items():
        files[f"{TRIGGERS_ROOT}/{trigger}"] = "".join(
            f"{r}\n" for r in sorted(registrants)
        ).encode()
    return files


def build_dpkg_database(packages: Sequence[Package]) -> dict[str, tuple[bytes, int]]:
    """Return the regular files of /var/lib/dpkg keyed by root-relative path."""
    files: dict[str, tuple[bytes, int]] = {}
    records: dict[str, str] = {}
    for package in packages:
        if package.database_name in records:
            raise ValueError(f"package is registered twice: {package.database_name}")
        conffile_paths, conffile_status = _conffiles(package)
        prefix = f"{INFO_ROOT}/{package.database_name}"
        for name, (content, mode) in package.members.items():
            if name not in _DERIVED_CONTROL_MEMBERS:
                files[f"{prefix}.{name}"] = (content, mode)
        files[f"{prefix}.list"] = ("".join(f"{p}\n" for p in package.paths).encode(), 0o644)
        files[f"{prefix}.md5sums"] = (
            "".join(
                f"{checksum}  {path}\n"
                for path, checksum in sorted(package.checksums.items())
                if path not in conffile_paths
            ).encode(),
            0o644,
        )
        records[package.database_name] = _status_record(package, conffile_status)

    status = "".join(f"{records[name]}\n\n" for name in sorted(records)).encode()
    files[f"{DPKG_ROOT}/status"] = (status, 0o644)
    files[f"{DPKG_ROOT}/status-old"] = (status, 0o644)
    files[f"{DPKG_ROOT}/available"] = (b"", 0o644)
    files[f"{INFO_ROOT}/format"] = (INFO_FORMAT, 0o644)
    info = {
        path: content for path, (content, _) in files.items() if path.startswith(INFO_ROOT + "/")
    }
    for path, content in _trigger_files(info).items():
        files[path] = (content, 0o644)
    return files


def write_tar(output: Path, files: dict[str, tuple[bytes, int]]) -> None:
    directories = {DPKG_ROOT, INFO_ROOT, TRIGGERS_ROOT, f"{DPKG_ROOT}/updates"}
    with tarfile.open(output, "w", format=tarfile.PAX_FORMAT) as archive:
        for path in sorted(directories):
            member = tarfile.TarInfo(f"./{path}")
            member.type = tarfile.DIRTYPE
            member.mode = 0o755
            archive.addfile(member)
        for path, (content, mode) in sorted(files.items()):
            member = tarfile.TarInfo(f"./{path}")
            member.mode = mode
            member.size = len(content)
            archive.addfile(member, io.BytesIO(content))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "packages",
        nargs="+",
        metavar="DEB",
        type=Path,
        help="The .deb file of every unpacked package.",
    )
    parser.add_argument("--zstd", type=Path, default=None)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    packages = [read_package(deb, zstd=args.zstd) for deb in args.packages]
    write_tar(args.output, build_dpkg_database(packages))


if __name__ == "__main__":
    main()
