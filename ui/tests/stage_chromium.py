"""Stage the Playwright shell, fonts and Jammy libraries as one runfiles tree."""

import os
import shutil
import subprocess
import sys
import tarfile
import zipfile
from pathlib import Path

# Use the executor's matched loader, glibc (>= 2.35) and compiler runtime.
# Mixing them with a second libc via LD_LIBRARY_PATH can break child processes.
SYSTEM = {
    "ld-linux-x86-64.so.2",
    "libc.so.6",
    "libdl.so.2",
    "libgcc_s.so.1",
    "libm.so.6",
    "libpthread.so.0",
    "libresolv.so.2",
    "librt.so.1",
    "libstdc++.so.6",
}


def stage(archive: Path, packages: Path, out: Path, patchelf: Path) -> None:
    libs = out / "lib"
    fonts = out / "fonts"
    libs.mkdir(parents=True, exist_ok=True)
    fonts.mkdir(exist_ok=True)
    with zipfile.ZipFile(archive) as chrome:
        chrome.extractall(out)
    shell = out / "chrome-headless-shell-linux64/chrome-headless-shell"
    shell.chmod(0o755)

    # Dereference SONAME links within the archive, never against the host.
    with tarfile.open(packages) as tar:
        entries = {Path(m.name.lstrip("/")): m for m in tar}
        available = {}
        for path, member in entries.items():
            if path.suffix == ".ttf":
                with (
                    tar.extractfile(member) as src,
                    (fonts / path.name).open("wb") as dst,
                ):
                    shutil.copyfileobj(src, dst)
            elif path.parent in (
                Path("lib/x86_64-linux-gnu"),
                Path("usr/lib/x86_64-linux-gnu"),
                Path("usr/lib/x86_64-linux-gnu/nss"),
            ):
                available[path.name] = path

        # Chromium's NSS modules are loaded dynamically, not via DT_NEEDED.
        pending = [shell, *sorted(shell.parent.glob("*.so*"))]
        provided = SYSTEM | {p.name for p in pending}
        needed = [
            "libsoftokn3.so",
            "libfreeblpriv3.so",
            "libnssckbi.so",
            "libnssdbm3.so",
        ]
        while pending or needed:
            if pending:
                # Read ELF metadata only. Never invoke the build host's loader.
                deps = subprocess.check_output(
                    [patchelf, "--print-needed", pending.pop()], text=True
                )
                needed.extend(deps.splitlines())
                continue
            name = needed.pop()
            if name in provided:
                continue
            if name not in available:
                raise ValueError(f"Unresolved browser dependency: {name}")
            path = available[name]
            member = entries[path]
            if member.issym():
                target = os.path.normpath(path.parent / member.linkname).lstrip("/")
                member = entries[Path(target)]
            if not member.isfile():
                raise ValueError(f"Expected a regular library: {name}")
            dest = libs / name
            with tar.extractfile(member) as src, dest.open("wb") as dst:
                shutil.copyfileobj(src, dst)
            provided.add(name)
            pending.append(dest)

    if not any(fonts.glob("*.ttf")):
        raise ValueError("Missing browser fonts")


if __name__ == "__main__":
    stage(*map(Path, sys.argv[1:]))
