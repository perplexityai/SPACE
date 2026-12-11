"""Minimal pytest entrypoint for Bazel space_py_test targets."""

import atexit
import os
from pathlib import Path
import shutil
import sys
import tempfile
import pytest


def _ensure_short_python_executable() -> None:
    """Shorten sys.executable for tests that embed it in #! shebangs (>127 bytes on Linux)."""
    if os.environ.get("BAZEL_SHORT_PYTHON_EXECUTABLE") != "1" or len(sys.executable) <= 100:
        return
    short_dir = Path(tempfile.mkdtemp(prefix="bzlpy-", dir="/tmp"))
    short_py = short_dir / "python3"
    short_py.symlink_to(os.path.realpath(sys.executable))
    sys.executable = str(short_py)
    atexit.register(shutil.rmtree, short_dir, True)


def _configure_tool_path(tmp: Path) -> None:
    tool_bins = [p for p in os.environ.get("BAZEL_TEST_TOOL_BINS", "").split(":") if p]
    if not tool_bins:
        return
    tool_dirs: list[str] = []
    for raw in tool_bins:
        tool_abs = os.path.abspath(raw)
        tool_dir = os.path.dirname(tool_abs)
        if os.path.basename(tool_abs) == "rustc":
            # Linux rustc resolves /proc/self/exe out of Bazel's runfiles tree,
            # so wrap it with an explicit --sysroot pointing at the runfiles sysroot.
            sysroot = os.path.dirname(tool_dir)
            wrapper_dir = tmp / "tool-wrappers"
            wrapper_dir.mkdir(parents=True, exist_ok=True)
            wrapper = wrapper_dir / "rustc"
            wrapper.write_text(
                "#!/bin/sh\n"
                "has_sysroot=0; is_compile=0\n"
                'for arg in "$@"; do case "$arg" in\n'
                "  --sysroot|--sysroot=*) has_sysroot=1 ;;\n"
                "  --crate-name|--crate-name=*|--test|*.rs) is_compile=1 ;;\n"
                "esac; done\n"
                'extra=""\n'
                f'[ "$has_sysroot" -eq 0 ] && extra="--sysroot \\"{sysroot}\\""\n'
                '[ "$is_compile" -eq 1 ] && extra="$extra -C linker-features=-lld -C link-self-contained=-linker"\n'
                f'eval exec \'"{tool_abs}"\' $extra \'"$@"\'\n',
                encoding="utf-8",
            )
            wrapper.chmod(0o755)
            tool_dirs.insert(0, str(wrapper_dir))
            os.environ["RUSTC"] = str(wrapper)
        if tool_dir not in tool_dirs:
            tool_dirs.append(tool_dir)
    existing = [os.environ["PATH"]] if os.environ.get("PATH") else []
    os.environ["PATH"] = os.pathsep.join(tool_dirs + existing)


def _stage_writable_workspace(repo_root: Path, tmp: Path) -> Path:
    writable = {Path(s).parts[0] for s in os.environ.get("BAZEL_WRITABLE_SUBDIRS", "").split(":") if s}
    if not writable:
        return repo_root
    work_root = tmp / "workspace"
    work_root.mkdir(parents=True, exist_ok=True)
    for entry in repo_root.iterdir():
        dest = work_root / entry.name
        if not dest.exists() and not dest.is_symlink():
            if entry.name in writable and entry.is_dir():
                shutil.copytree(entry, dest, symlinks=False)
            else:
                dest.symlink_to(entry)
    os.chdir(work_root)
    return work_root


def main() -> int:
    os.environ.setdefault("PYTHONDONTWRITEBYTECODE", "1")
    os.environ.pop("PYTHONSAFEPATH", None)

    tmp = Path(os.environ.get("TEST_TMPDIR", "/tmp")).resolve()
    (tmp / "home").mkdir(parents=True, exist_ok=True)
    for var, sub in (
        ("HOME", "home"),
        ("XDG_CACHE_HOME", "cache"),
        ("XDG_CONFIG_HOME", "config"),
        ("XDG_DATA_HOME", "data"),
        ("HELM_CACHE_HOME", "helm-cache"),
        ("HELM_CONFIG_HOME", "helm-config"),
        ("HELM_DATA_HOME", "helm-data"),
    ):
        os.environ.setdefault(var, str(tmp / sub))

    _ensure_short_python_executable()
    _configure_tool_path(tmp)
    work_root = _stage_writable_workspace(Path.cwd().resolve(), tmp)
    if str(work_root) not in sys.path:
        sys.path.insert(0, str(work_root))

    return pytest.main([
        "-c", "/dev/null",
        "-p", "no:cacheprovider",
        "--rootdir", str(work_root),
        "-ra",
        "--strict-config",
        "--strict-markers",
        *sys.argv[1:],
    ])


if __name__ == "__main__":
    raise SystemExit(main())
