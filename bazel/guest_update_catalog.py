"""Build the stamped guest-update catalog layer for space-worker OCI images."""

import pathlib
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile


def _normalized(info: tarfile.TarInfo) -> tarfile.TarInfo:
    info.uid = info.gid = info.mtime = 0
    info.uname = info.gname = ""
    if info.isdir():
        info.mode = 0o755
    return info


def main() -> int:
    # Package before crossing an action boundary: Bazel tree artifacts lose
    # the installer's distinct lock, descriptor and executable permissions.
    with tempfile.TemporaryDirectory() as directory:
        root = pathlib.Path(directory)
        _install(root)
        with tarfile.open(sys.argv[2], "w") as layer:
            for path in sorted(root.iterdir()):
                layer.add(path, arcname=path.name, filter=_normalized)
    return 0


def _install(out: pathlib.Path) -> None:
    (
        info_path,
        _output_tar,
        spaced_bin,
        spaced_svc_bin,
        required_since_path,
        version,
        arch,
        agent_bundle_tool,
        install_agent_bundle_tool,
    ) = sys.argv[1:10]

    status: dict[str, str] = {}
    info = pathlib.Path(info_path)
    if info.exists():
        for line in info.read_text(encoding="utf-8").splitlines():
            if " " in line:
                k, v = line.split(" ", 1)
                status[k] = v.strip()

    sha = status.get("STABLE_GIT_SHA", "unknown")
    build_time = status.get("STABLE_BUILD_TIME", "")

    if re.fullmatch(r"[0-9a-f]{40,64}", sha):
        if not build_time or build_time == "unknown":
            sys.exit("STABLE_BUILD_TIME must be set for stamped release builds")
        required_since = (
            pathlib.Path(required_since_path).read_text(encoding="utf-8").strip()
        )
        with tempfile.TemporaryDirectory() as stage_str:
            stage = pathlib.Path(stage_str)
            spaced_dir = stage / "opt/space/data/spaced"
            spaced_dir.mkdir(parents=True, exist_ok=True)
            shutil.copy2(spaced_bin, spaced_dir / "spaced")
            shutil.copy2(spaced_svc_bin, spaced_dir / "spaced-svc")
            (spaced_dir / "spaced").chmod(0o755)
            (spaced_dir / "spaced-svc").chmod(0o755)
            subprocess.run(
                [
                    agent_bundle_tool,
                    str(spaced_dir),
                    "--revision",
                    sha,
                    "--built-at",
                    build_time,
                    "--version",
                    version,
                    "--guest-update-required-since",
                    required_since,
                    "--arch",
                    arch,
                ],
                check=True,
                stdout=subprocess.DEVNULL,
            )
            subprocess.run(
                [
                    install_agent_bundle_tool,
                    str(spaced_dir),
                    "--root",
                    str(out.resolve()),
                ],
                check=True,
                stdout=subprocess.DEVNULL,
            )
            out_spaced = out / "opt/space/data/spaced"
            out_spaced.mkdir(parents=True, exist_ok=True)
            shutil.copy2(spaced_dir / "artifact.json", out_spaced / "artifact.json")
            (out_spaced / "artifact.json").chmod(0o644)
    else:
        (out / "opt/space/guest-update").mkdir(parents=True, exist_ok=True)
        (out / "etc/space/guest-update").mkdir(parents=True, exist_ok=True)


if __name__ == "__main__":
    raise SystemExit(main())
