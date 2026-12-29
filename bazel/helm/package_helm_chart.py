"""Package a Helm chart and its pinned subchart archives hermetically.

Invoked by //bazel/helm:helm_chart.bzl (space_helm_packaged_chart). Stages the
chart's declared source files and subchart .tgz dependencies into a temporary
directory, runs the pinned Helm binary's `helm package` with sandbox-local
HELM_*_HOME directories, and writes the resulting archive to the declared
Bazel output path without touching the source tree.
"""

from __future__ import annotations

import argparse
import gzip
import os
import pathlib
import shutil
import subprocess
import tarfile
import tempfile


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--helm", required=True, help="Path to the pinned helm binary.")
    parser.add_argument(
        "--chart-yaml", required=True, help="Path to the chart's Chart.yaml."
    )
    parser.add_argument("--output", required=True, help="Declared output .tgz path.")
    parser.add_argument(
        "--src",
        action="append",
        default=[],
        help="Chart source file to stage (relative to --chart-yaml's parent directory).",
    )
    parser.add_argument(
        "--dep",
        action="append",
        default=[],
        help="Subchart .tgz archive to stage under charts/.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    helm_bin = pathlib.Path(args.helm).resolve()
    chart_yaml = pathlib.Path(args.chart_yaml).absolute()
    chart_root = chart_yaml.parent
    out_path = pathlib.Path(args.output)

    with tempfile.TemporaryDirectory(prefix="space-helm-pkg-") as tmp:
        tmp_path = pathlib.Path(tmp)
        stage_dir = tmp_path / "chart" / chart_root.name
        stage_dir.mkdir(parents=True)

        for raw_src in args.src:
            # Preserve the declared chart-relative name of linked files, e.g.
            # identity/node-identities.sh, while copying their actual contents.
            src_path = pathlib.Path(raw_src).absolute()
            rel = src_path.relative_to(chart_root)
            dest = stage_dir / rel
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src_path, dest)

        if args.dep:
            charts_dir = stage_dir / "charts"
            charts_dir.mkdir(parents=True, exist_ok=True)
            for raw_dep in args.dep:
                dep_path = pathlib.Path(raw_dep).resolve()
                shutil.copy2(dep_path, charts_dir / dep_path.name)

        pkg_out_dir = tmp_path / "out"
        pkg_out_dir.mkdir()
        helm_home = tmp_path / "helm-home"
        helm_home.mkdir()

        env = os.environ.copy()
        env["HELM_CACHE_HOME"] = str(helm_home / "cache")
        env["HELM_CONFIG_HOME"] = str(helm_home / "config")
        env["HELM_DATA_HOME"] = str(helm_home / "data")

        subprocess.run(
            [
                str(helm_bin),
                "package",
                "--destination",
                str(pkg_out_dir),
                str(stage_dir),
            ],
            check=True,
            env=env,
        )

        archives = sorted(pkg_out_dir.glob("*.tgz"))
        if len(archives) != 1:
            raise RuntimeError(
                f"expected exactly 1 packaged archive in {pkg_out_dir}, got {archives}"
            )

        out_path.parent.mkdir(parents=True, exist_ok=True)
        # Helm stamps each entry with the wall clock. Keep the archive stable
        # across equivalent builds so it can be a downstream action input.
        with (
            tarfile.open(archives[0]) as src,
            out_path.open("wb") as output,
            gzip.GzipFile(filename="", fileobj=output, mode="wb", mtime=0) as gz,
            tarfile.open(fileobj=gz, mode="w|") as dst,
        ):
            for entry in sorted(src.getmembers(), key=lambda e: e.name):
                entry.mtime = 0
                entry.uid = entry.gid = 0
                entry.uname = entry.gname = ""
                entry.mode = 0o755 if entry.isdir() else 0o644
                dst.addfile(entry, src.extractfile(entry))

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
