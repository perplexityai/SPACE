#!/usr/bin/env python3
"""Build an OCI tar layer with the files Debian maintainer scripts write.

deb_layer unpacks packages without running their preinst and postinst. For the
packages the --layer tars add to the base, this tool writes what those scripts
leave behind, using only the mechanisms in run_outputs. A YAML config from the
caller says which package uses which:

    packages:
      <name>:
        outputs: [{<mechanism>: {<args>}}, ...]
        no_image_effect: <why the scripts change nothing in the image>
        left_open: <what the scripts do that no output reproduces>

Every added package with a preinst, postinst or `interest` trigger must have an
entry; entries for packages no layer adds are ignored, so one config can serve
several images. Outputs never replace a path the image already has.

Usage:
    deb_script_outputs.py --base-oci-dir DIR --layer TAR [--layer TAR ...] \\
        --config YAML --out layer.tar
"""

from __future__ import annotations

import argparse
import io
import posixpath
import re
import tarfile
from pathlib import Path

import yaml

try:
    import verify_oci_image as oci
except ImportError:  # pragma: no cover - Bazel runfiles import path
    from bazel import verify_oci_image as oci

_INFO = "/var/lib/dpkg/info/"
_TAR_TYPES = {
    "dir": tarfile.DIRTYPE,
    "symlink": tarfile.SYMTYPE,
    "file": tarfile.REGTYPE,
}


def fail(message: str):
    raise SystemExit("deb_script_outputs: " + message)


class Image:
    """The replayed filesystem, including the outputs written so far."""

    def __init__(self, entries: dict[str, oci.FsEntry]):
        self.entries, self.outputs = entries, {}  # outputs: path -> contents
        self._layers: dict[Path, tarfile.TarFile] = {}

    def get(self, path: str) -> oci.FsEntry | None:
        return oci.resolve_fs_path(self.entries, path)

    def read(self, path: str) -> bytes:
        entry = self.get(path)
        if entry is None or entry.kind != "file":
            fail(f"{path} is not a file")
        if entry.path in self.outputs:
            return self.outputs[entry.path]
        if entry.layer_mode == "r:":
            return oci.read_entry_bytes(entry)
        if entry.layer_path not in self._layers:  # decompress each layer once
            with tarfile.open(entry.layer_path, entry.layer_mode) as tf:
                tf.fileobj.seek(0)
                raw = io.BytesIO(tf.fileobj.read())
            self._layers[entry.layer_path] = tarfile.open(fileobj=raw)  # noqa: SIM115
        return self._layers[entry.layer_path].extractfile(entry.member_name).read()

    def listdir(self, path: str) -> list[str]:
        entry = self.get(path)
        if entry is None or entry.kind != "dir":
            return []
        prefix = entry.path.rstrip("/") + "/"
        return sorted(
            p[len(prefix) :]
            for p in self.entries
            if p.startswith(prefix) and "/" not in p[len(prefix) :]
        )

    def write(self, path, kind, mode=0o644, data=b"", target="", replace=False):
        path = oci._resolve_parent_path(self.entries, oci.normalize_path(path))
        if path in self.entries and not replace:
            fail(f"{path} already exists")
        parent = self.get(posixpath.dirname(path))
        if parent is None or parent.kind != "dir":
            fail(f"{path}: parent is not a directory")
        self.entries[path] = oci.FsEntry(path, kind, mode, 0, 0, target, size=len(data))
        self.outputs[path] = data


def heredoc(script: str, path: str) -> bytes:
    """The body of the script's one `cat > PATH <<EOF` that needs no expansion.

    The redirect may also follow the heredoc operator, as in `cat <<EOF > PATH`.
    """
    to = rf">\s*{re.escape(path)}"
    op = r"<<(-?)\s*(['\"]?)(\w+)\2"
    found = [
        m
        for form in (rf"cat\s*{to}\s*{op}", rf"cat\s*{op}\s*{to}")
        for m in re.finditer(form + r"[ \t]*\n", script)
    ]
    if len(found) != 1:
        fail(f"expected one heredoc for {path} in the postinst, found {len(found)}")
    strip, quote, delim = found[0].groups()
    body = []
    for line in script[found[0].end() :].splitlines(keepends=True):
        line = line.lstrip("\t") if strip else line
        if line.rstrip("\n") == delim:
            break
        body.append(line)
    else:
        fail(f"unterminated heredoc for {path}")
    if not quote and re.search(r"[$`\\]", "".join(body)):
        fail(f"heredoc for {path} needs shell expansion")
    return "".join(body).encode()


def trigger_interests(image: Image, package: str, triggers: str) -> None:
    """The /var/lib/dpkg/triggers/<name> lines dpkg adds for `interest` triggers."""
    for words in (line.split("#")[0].split() for line in triggers.splitlines()):
        if not words or not words[0].startswith("interest"):
            continue
        if words[1].startswith("/"):
            fail(f"{package}: file trigger {words[1]} is not supported")
        path = "/var/lib/dpkg/triggers/" + words[1]
        if path in image.outputs:
            fail(f"{path}: two packages add interests")
        line = package + ("/noawait" if words[0] == "interest-noawait" else "") + "\n"
        old = image.read(path) if image.get(path) else b""
        image.write(path, "file", 0o644, old + line.encode(), replace=True)


def run_outputs(image: Image, package: str, scripts: dict[str, str], outputs) -> None:
    for item in outputs:
        ((mechanism, args),) = item.items()
        args = args or {}
        mode = args.get("mode", "0644")
        if not isinstance(mode, str) or not re.fullmatch(r"[0-7]{3,4}", mode):
            fail(f'{package}: mode {mode!r} must be a quoted octal string like "0644"')
        mode = int(mode, 8)
        if mechanism == "make-dir":  # mkdir -m MODE PATH
            image.write(args["path"], "dir", mode)
        elif mechanism == "write-file":  # literal content
            image.write(args["path"], "file", mode, args["content"].encode())
        elif mechanism == "copy-file":  # cp -p FROM TO
            data = image.read(args["from"])
            image.write(args["to"], "file", image.get(args["from"]).mode, data)
        elif mechanism == "symlink":  # ln -s TARGET PATH
            image.write(args["path"], "symlink", 0o777, target=args["target"])
        elif mechanism == "extract-postinst-heredoc":
            data = heredoc(scripts.get("postinst", ""), args["path"])
            image.write(args["path"], "file", mode, data)
        elif mechanism == "trigger-interests":
            trigger_interests(image, package, scripts.get("triggers", ""))
        else:
            fail(f"{package}: unsupported output {item}")


def build(base_oci_dir: Path, layers: list[Path], config_path: Path, out: Path) -> None:
    _, base_layers = oci.load_oci_image(base_oci_dir, "linux/amd64")
    image = Image(oci.replay_layers(base_layers + layers))
    packages = (yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}).get(
        "packages", {}
    )
    keys = {"outputs", "no_image_effect", "left_open"}
    errors = [f"{p}: unknown keys" for p, e in packages.items() if set(e) - keys]
    errors += [
        f"{p}: needs outputs or a no_image_effect/left_open reason"
        for p, e in packages.items()
        if not e.get("outputs")
        and not any(
            str(e.get(k) or "").strip() for k in ("no_image_effect", "left_open")
        )
    ]
    added = sorted(
        p.removesuffix(".list")
        for p, e in image.entries.items()
        if p.startswith(_INFO) and p.endswith(".list") and e.layer_path in layers
    )
    for info in added:
        scripts = {
            s: image.read(f"{info}.{s}").decode()
            for s in ("preinst", "postinst", "triggers")
            if f"{info}.{s}" in image.entries
        }
        name = posixpath.basename(info)  # with :arch for Multi-Arch: same
        package = name.split(":")[0]
        entry = packages.get(package)
        interests = re.search(
            r"^\s*interest", scripts.get("triggers", ""), re.MULTILINE
        )
        if not (interests or "preinst" in scripts or "postinst" in scripts):
            if entry:
                errors.append(f"{package}: has no maintainer scripts or interests")
        elif not entry:
            errors.append(f"{package}: maintainer scripts not covered by the config")
        elif interests and {"trigger-interests": {}} not in entry.get("outputs", []):
            errors.append(f"{package}: interest triggers need trigger-interests")
        else:
            run_outputs(image, name, scripts, entry.get("outputs", []))
    if errors:
        fail("config does not match the packages:\n  " + "\n  ".join(errors))

    with tarfile.open(out, "w", format=tarfile.GNU_FORMAT) as dst:
        for path, data in sorted(image.outputs.items()):
            entry, info = image.entries[path], tarfile.TarInfo(path.lstrip("/"))
            info.type, info.mode = _TAR_TYPES[entry.kind], entry.mode
            info.linkname, info.size = entry.linkname, len(data)
            info.uname = info.gname = "root"
            dst.addfile(info, io.BytesIO(data))


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-oci-dir", type=Path, required=True)
    parser.add_argument("--layer", type=Path, action="append", required=True)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    build(args.base_oci_dir, args.layer, args.config, args.out)


if __name__ == "__main__":
    main()
