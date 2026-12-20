"""Package the worker's complete AWS CLI distribution with its ZIP modes."""

import stat
import sys
import tarfile
import zipfile
from pathlib import PurePosixPath


def build_layer(archive: str, output: str, version: str) -> None:
    base = "usr/local/aws-cli/v2"
    install = f"{base}/{version}"
    # TarInfo defaults to root ownership and epoch timestamps. Read the ZIP
    # directly: extracting to Bazel source files loses per-file permissions.
    with zipfile.ZipFile(archive) as source, tarfile.open(output, "w") as layer:
        for directory in ("usr/local/aws-cli", base, install, f"{install}/bin"):
            entry = tarfile.TarInfo(directory)
            entry.type = tarfile.DIRTYPE
            entry.mode = 0o755
            layer.addfile(entry)
        for item in sorted(source.infolist(), key=lambda info: info.filename):
            if not item.filename.startswith("aws/dist/"):
                continue
            path = PurePosixPath(item.filename).relative_to("aws")
            if ".." in path.parts:
                raise ValueError(f"Invalid distribution path: {path}")
            entry = tarfile.TarInfo(f"{install}/{path}")
            entry.mode = stat.S_IMODE(item.external_attr >> 16)
            if item.is_dir():
                entry.type = tarfile.DIRTYPE
                layer.addfile(entry)
            else:
                entry.size = item.file_size
                with source.open(item) as data:
                    layer.addfile(entry, data)
        for name, target in (
            (f"{install}/bin/aws", "../dist/aws"),
            (f"{install}/bin/aws_completer", "../dist/aws_completer"),
            (f"{base}/current", f"/{install}"),
            ("usr/local/bin/aws", f"/{base}/current/bin/aws"),
        ):
            link = tarfile.TarInfo(name)
            link.type = tarfile.SYMTYPE
            link.mode = 0o777
            link.linkname = target
            layer.addfile(link)


if __name__ == "__main__":
    build_layer(*sys.argv[1:])
