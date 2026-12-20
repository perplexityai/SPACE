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
    triggers:
      <name>: {same keys, for what the interested packages do when triggered}

Every added package with a preinst, postinst or `interest` trigger, and every
trigger an added package activates (explicitly or through a file trigger), must
have an entry; other entries are ignored, so one config can serve several
images. Outputs never replace a path the image already has, except ld-cache.

Before anything else, the action checks its mechanisms against the base: the
base's /etc/ld.so.cache must equal ld-cache of the base alone, and when the
base has ca-certificates installed, the links and bundle derived from its own
/etc/ca-certificates.conf must equal its /etc/ssl/certs.

Usage:
    deb_script_outputs.py --base-oci-dir DIR --layer TAR [--layer TAR ...] \\
        --config YAML --out layer.tar
"""

from __future__ import annotations

import argparse
import base64
import fnmatch
import functools
import hashlib
import io
import posixpath
import re
import struct
import tarfile
from pathlib import Path

import yaml

try:
    import verify_oci_image as oci
except ImportError:  # pragma: no cover - Bazel runfiles import path
    from bazel import verify_oci_image as oci

_INFO = "/var/lib/dpkg/info/"
_CA_SHARE = "/usr/share/ca-certificates"
_CA_LOCAL = "/usr/local/share/ca-certificates"
_CERTS = "/etc/ssl/certs"
_BUNDLE = _CERTS + "/ca-certificates.crt"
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


def _tlv(der: bytes, i: int) -> tuple[int, int, int]:
    tag, n, i = der[i], der[i + 1], i + 2
    if n & 0x80:
        n, i = int.from_bytes(der[i : i + (n & 0x7F)], "big"), i + (n & 0x7F)
    return tag, i, i + n


def _der(tag: int, value: bytes) -> bytes:
    n = len(value)
    if n < 0x80:
        return bytes([tag, n]) + value
    size = n.to_bytes((n.bit_length() + 7) // 8, "big")
    return bytes([tag, 0x80 | len(size)]) + size + value


# ASN.1 string types OpenSSL converts to UTF8String before hashing.
_STRINGS = dict.fromkeys((0x13, 0x14, 0x16, 0x1A), "latin-1")
_STRINGS |= {0x0C: "utf-8", 0x1C: "utf-32-be", 0x1E: "utf-16-be"}
_LOWER = bytes.maketrans(bytes(range(65, 91)), bytes(range(97, 123)))


def subject_hash(der: bytes) -> str:
    """`openssl x509 -subject_hash` (X509_NAME_hash) of a DER certificate."""
    i = _tlv(der, _tlv(der, 0)[1])[1]
    tag, _, end = _tlv(der, i)
    i = end if tag == 0xA0 else i  # explicit version
    for _ in range(4):  # serial, signature, issuer, validity
        i = _tlv(der, i)[2]
    _, i, end = _tlv(der, i)
    canon = b""
    while i < end:  # each RDN: canonicalized attributes in DER SET order
        _, j, rdn_end = _tlv(der, i)
        attrs = []
        while j < rdn_end:
            _, k, j = _tlv(der, j)
            oid_end = _tlv(der, k)[2]
            tag, vs, ve = _tlv(der, oid_end)
            value = der[oid_end:ve]
            if tag in _STRINGS:  # trim, collapse whitespace, ASCII lowercase
                words = der[vs:ve].decode(_STRINGS[tag]).encode().split()
                value = _der(0x0C, b" ".join(words).translate(_LOWER))
            attrs.append(_der(0x30, der[k:oid_end] + value))
        canon += _der(0x31, b"".join(sorted(attrs)))
        i = rdn_end
    return hashlib.sha1(canon).digest()[3::-1].hex()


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


def ca_links(image: Image, conf: bytes) -> tuple[dict[str, str], bytes]:
    """update-ca-certificates' /etc/ssl/certs/*.pem links and bundle for conf."""
    lines = [line.strip() for line in conf.decode().splitlines()]
    paths = [f"{_CA_SHARE}/{c}" for c in lines if c and c[0] not in "#!"]
    paths += [
        f"{_CA_LOCAL}/{n}" for n in image.listdir(_CA_LOCAL) if n.endswith(".crt")
    ]
    links, bundle = {}, b""
    for path in paths:
        # sed -e 's/ /_/g' -e 's/[()]/=/g' -e 's/,/_/g'
        name = posixpath.basename(path).removesuffix(".crt").replace(" ", "_")
        links[re.sub("[()]", "=", name).replace(",", "_") + ".pem"] = path
        data = image.read(path)
        bundle += data if data.endswith(b"\n") else data + b"\n"
    return links, bundle


def hash_links(image: Image, names: list[str]) -> dict[str, str]:
    """`openssl rehash` links for /etc/ssl/certs holding these names."""
    links, seen = {}, {}
    for name in sorted(names):
        if not re.search(r"\.(pem|crt|cer|crl)$", name):
            continue
        text = image.read(f"{_CERTS}/{name}").decode("latin-1")
        if "-----BEGIN X509 CRL-----" in text:
            fail(f"{_CERTS}/{name}: CRLs are not supported")
        pems = re.findall(r"-----BEGIN CERTIFICATE-----(.*?)-----END", text, re.DOTALL)
        if len(pems) != 1:
            continue  # rehash skips files without exactly one certificate
        der = base64.b64decode("".join(pems[0].split()))
        digests = seen.setdefault(subject_hash(der), [])
        if hashlib.sha1(der).digest() not in digests:
            links[f"{subject_hash(der)}.{len(digests)}"] = name
            digests.append(hashlib.sha1(der).digest())
    return links


def ca_rehash(image: Image, conf_path: str) -> None:
    """update-ca-certificates after a fresh install that enables every certificate."""
    crts = sorted(
        p[len(_CA_SHARE) + 1 :]
        for p, e in image.entries.items()
        if p.startswith(_CA_SHARE + "/") and p.endswith(".crt") and e.kind == "file"
    )
    conf = image.read(conf_path) + "".join(c + "\n" for c in crts).encode()
    image.write(conf_path, "file", 0o644, conf, replace=True)
    links, bundle = ca_links(image, conf)
    image.write(_BUNDLE, "file", 0o644, bundle)
    for name, target in links.items():
        image.write(f"{_CERTS}/{name}", "symlink", 0o777, target=target)
    for name, target in hash_links(image, image.listdir(_CERTS)).items():
        image.write(f"{_CERTS}/{name}", "symlink", 0o777, target=target)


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


# ASCII digits only, like glibc's _dl_cache_libcmp.
_DIGITS = "0123456789"
_HWCAP_DIRS = {"glibc-hwcaps", "haswell", "i686", "tls", "x86_64", "xeon_phi"}
_LD_CACHE = "/etc/ld.so.cache"
_LD_MAGIC = b"glibc-ld.so.cache1.1"


def _libcmp(a: str, b: str) -> int:
    """glibc _dl_cache_libcmp: compare names, digit runs as numbers."""
    i = j = 0
    while i < len(a):
        if a[i] in _DIGITS:
            if j >= len(b) or b[j] not in _DIGITS:
                return 1
            si, sj = i, j
            while i < len(a) and a[i] in _DIGITS:
                i += 1
            while j < len(b) and b[j] in _DIGITS:
                j += 1
            if int(a[si:i]) != int(b[sj:j]):
                return int(a[si:i]) - int(b[sj:j])
            continue
        if j < len(b) and b[j] in _DIGITS:
            return -1
        if j >= len(b) or a[i] != b[j]:
            return ord(a[i]) - (ord(b[j]) if j < len(b) else 0)
        i, j = i + 1, j + 1
    return -(ord(b[j]) if j < len(b) else 0)


def _soname(elf: bytes) -> tuple[bool, str | None]:
    """(is an x86-64 shared object ldconfig caches, its DT_SONAME)."""
    if elf[:5] != b"\x7fELF\x02" or struct.unpack_from("<HH", elf, 16) != (3, 62):
        return False, None
    (phoff,) = struct.unpack_from("<Q", elf, 32)
    size, count = struct.unpack_from("<HH", elf, 54)
    phdrs = [
        struct.unpack_from("<IIQQQQQQ", elf, phoff + k * size) for k in range(count)
    ]
    dynamic = [p for p in phdrs if p[0] == 2]  # PT_DYNAMIC
    if not dynamic or dynamic[0][5] == 0:
        return False, None
    tags, off = {}, dynamic[0][2]
    while (tag := struct.unpack_from("<qQ", elf, off))[0] != 0:
        tags.setdefault(tag[0], tag[1])
        off += 16
    if 5 not in tags:  # DT_STRTAB
        return False, None
    load = next((p for p in phdrs if p[0] == 1 and p[3] <= tags[5] < p[3] + p[5]), None)
    if 14 not in tags:  # DT_SONAME
        return True, None
    start = tags[5] - (load[3] - load[2] if load else 0) + tags[14]
    return True, elf[start : elf.index(b"\0", start)].decode()


def _ld_dirs(image: Image, conf: str = "/etc/ld.so.conf") -> list[str]:
    dirs = []
    for line in image.read(conf).decode().splitlines():
        line = line.split("#", 1)[0].strip()
        if line.startswith(("include ", "include\t")):
            for pattern in line[8:].split():
                parent, glob = posixpath.split(pattern)
                if not parent.startswith("/") or re.search(r"[*?[]", parent):
                    fail(f"{conf}: unsupported include {pattern}")
                for name in image.listdir(parent):
                    if fnmatch.fnmatchcase(name, glob):
                        dirs += _ld_dirs(image, f"{parent}/{name}")
        elif line.startswith(("hwcap ", "hwcap\t")):
            fail(f"{conf}: hwcap lines are not supported")
        elif line:
            dirs.append(line.rstrip("/"))
    return dirs


def ld_cache(image: Image) -> bytes:
    """What ldconfig writes to /etc/ld.so.cache; fails if it would add links."""
    base = image.read(_LD_CACHE)
    if not base.startswith(_LD_MAGIC):
        fail(f"{_LD_CACHE} is not in the glibc-ld.so.cache1.1 format")
    seen, libs = set(), []
    dirs = _ld_dirs(image) + ["/lib/x86_64-linux-gnu", "/usr/lib/x86_64-linux-gnu"]
    for d in dirs:
        entry = image.get(d)
        if entry is None or entry.kind != "dir" or entry.path in seen:
            continue
        seen.add(entry.path)
        found = {}  # soname -> (name, is_link)
        for name in image.listdir(d):
            target = image.get(f"{d}/{name}")
            if target is not None and target.kind == "dir" and name in _HWCAP_DIRS:
                fail(f"hwcap subdirectory {d}/{name} is not supported")
            dso = name.startswith(("ld.so.", "ld64.so.")) or (
                name.startswith(("lib", "ld-")) and ".so" in name
            )
            if target is None or target.kind != "file" or not dso:
                continue
            ok, soname = _soname(image.read(target.path))
            if not ok:
                continue
            soname = soname or name
            real = posixpath.basename(target.path)
            is_link = image.entries[f"{entry.path}/{name}"].kind == "symlink" and (
                real == soname or (real.endswith(".so") and soname.startswith(real))
            )
            soname = name if is_link else soname
            old = found.get(soname)
            if (
                old is None
                or (not is_link and old[1])
                or (is_link == old[1] and _libcmp(old[0], name) < 0)
            ):
                found[soname] = (name, is_link)
        for soname, (name, _) in found.items():
            link = image.get(f"{d}/{soname}")
            if link is None or link.path != image.get(f"{d}/{name}").path:
                fail(f"ldconfig would link {d}/{soname} to {name}")
            libs.append((soname, f"{d}/{soname}"))
    # glibc's compare(): descending library name, entries in input order.
    libs.sort(key=functools.cmp_to_key(lambda a, b: _libcmp(b[0], a[0])))
    # The string table is sorted by suffix so tails are shared.
    strings, table, offsets = (
        sorted({s for lib in libs for s in lib}, key=lambda s: s[::-1]),
        b"",
        {},
    )
    prev = b""
    for s in reversed(strings):
        raw = s.encode()
        if prev.endswith(raw):
            offsets[s] = offsets[prev.decode()] + len(prev) - len(raw)
        else:
            offsets[s], prev = len(table), raw
            table += raw + b"\0"
    header = 48 + 24 * len(libs)
    ext = (header + len(table) + 3) // 4 * 4
    out = _LD_MAGIC + struct.pack("<IIB3xI3I", len(libs), len(table), 2, ext, 0, 0, 0)
    for soname, path in libs:  # FLAG_ELF_LIBC6 | FLAG_X8664_LIB64
        out += struct.pack(
            "<iIIIQ", 0x0303, header + offsets[soname], header + offsets[path], 0, 0
        )
    out = (out + table).ljust(ext, b"\0")
    # The generator extension section, copied from the base's cache.
    base_ext = struct.unpack_from("<I", base, 32)[0]
    magic, count = struct.unpack_from("<II", base, base_ext)
    sections = [
        struct.unpack_from("<IIII", base, base_ext + 8 + 16 * k) for k in range(count)
    ]
    if magic != 0xEAA42174 or [t for t, *_ in sections] != [0]:
        fail(f"{_LD_CACHE}: unsupported extension sections")
    generator = base[sections[0][2] : sections[0][2] + sections[0][3]]
    out += struct.pack("<II4I", magic, 1, 0, 0, ext + 24, len(generator))
    return out + generator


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
        elif mechanism == "ca-rehash" and args.get("enable") == "all":
            ca_rehash(image, args["conf"])
        elif mechanism == "ld-cache":
            image.write(_LD_CACHE, "file", 0o644, ld_cache(image), replace=True)
        elif mechanism == "trigger-interests":
            trigger_interests(image, package, scripts.get("triggers", ""))
        else:
            fail(f"{package}: unsupported output {item}")


def check_base(base: Image) -> None:
    """Fail unless ld-cache and ca-rehash reproduce what the base's scripts wrote."""
    if base.get(_LD_CACHE) and ld_cache(base) != base.read(_LD_CACHE):
        fail(f"ld-cache does not reproduce the base's {_LD_CACHE}")
    status = base.read("/var/lib/dpkg/status").decode()
    if not re.search(
        r"^Package: ca-certificates\n(.+\n)*Status: .* installed$", status, re.MULTILINE
    ):
        return
    links, bundle = ca_links(base, base.read("/etc/ca-certificates.conf"))
    names = base.listdir(_CERTS)
    links |= hash_links(base, names)
    entries = [base.entries[f"{_CERTS}/{n}"] for n in names]
    actual = {posixpath.basename(e.path): e.linkname for e in entries if e.linkname}
    if links != actual or base.read(_BUNDLE) != bundle:
        fail(f"ca-rehash does not reproduce the base's {_CERTS}")


def build(base_oci_dir: Path, layers: list[Path], config_path: Path, out: Path) -> None:
    _, base_layers = oci.load_oci_image(base_oci_dir, "linux/amd64")
    check_base(Image(oci.replay_layers(base_layers)))
    image = Image(oci.replay_layers(base_layers + layers))
    config = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    packages, triggers = config.get("packages", {}), config.get("triggers", {})
    keys = {"outputs", "no_image_effect", "left_open"}
    errors = [
        f"{p}: unknown keys"
        for p, e in {**packages, **triggers}.items()
        if set(e) - keys
    ]
    errors += [
        f"{p}: needs outputs or a no_image_effect/left_open reason"
        for p, e in {**packages, **triggers}.items()
        if not e.get("outputs")
        and not any(
            str(e.get(k) or "").strip() for k in ("no_image_effect", "left_open")
        )
    ]
    file_triggers = (
        [
            line.split()[0]
            for line in image.read("/var/lib/dpkg/triggers/File").decode().splitlines()
        ]
        if image.get("/var/lib/dpkg/triggers/File")
        else []
    )
    activated = set()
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
        for line in scripts.get("triggers", "").splitlines():
            words = line.split("#")[0].split()
            if words and words[0].startswith("activate"):
                activated.add(words[1])
        paths = image.read(f"{info}.list").decode().splitlines()
        activated |= {
            t for t in file_triggers for p in paths if p == t or p.startswith(t + "/")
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
    for trigger in sorted(activated):  # dpkg runs triggers after configuring
        if trigger not in triggers:
            errors.append(f"trigger {trigger}: activated but not covered by the config")
        else:
            run_outputs(image, trigger, {}, triggers[trigger].get("outputs", []))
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
