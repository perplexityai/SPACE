"""Hermetic runner for SPACE documentation builds and guide tests."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile

from python.runfiles import runfiles


def _resolve_tool(rloc: str) -> Path:
    rf = runfiles.Create()
    if rf is None:
        raise RuntimeError(f"Unable to initialize Bazel runfiles for {rloc}")
    resolved = rf.Rlocation(rloc)
    if not resolved or not Path(resolved).exists():
        raise FileNotFoundError(f"Failed to resolve runfile: {rloc}")
    return Path(resolved).resolve()


def _strip_bazel_out_prefix(path: str) -> str:
    parts = Path(path).parts
    if len(parts) >= 4 and parts[0] == "bazel-out" and parts[2] == "bin":
        return str(Path(*parts[3:]))
    return path


def _copy_writable(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, dst, follow_symlinks=True)
    mode = dst.stat().st_mode
    dst.chmod(mode | stat.S_IWUSR)


def _stage_inputs(work_dir: Path, pairs: list[tuple[str, Path]]) -> None:
    work_dir.mkdir(parents=True, exist_ok=True)
    for rel, src in pairs:
        _copy_writable(src, work_dir / rel)


def _load_input_pairs(
    repo_inputs: list[str],
    manifest: str | None,
) -> list[tuple[str, Path]]:
    pairs: list[tuple[str, Path]] = []
    if manifest:
        for line in Path(manifest).read_text(encoding="utf-8").splitlines():
            if not line:
                continue
            rel, src = line.split("\t", 1)
            pairs.append((rel, Path(src)))
    for item in repo_inputs:
        if not item:
            continue
        pairs.append((_strip_bazel_out_prefix(item), Path(item).resolve()))
    return pairs


def _compute_snapshot_commit(pairs: list[tuple[str, Path]]) -> str:
    """Compute a deterministic 40-hex-character snapshot revision from staged inputs."""
    digest = hashlib.sha256()
    for rel, src in sorted(pairs, key=lambda item: item[0]):
        digest.update(rel.encode("utf-8"))
        digest.update(b"\0")
        digest.update(src.read_bytes())
        digest.update(b"\0")
    return digest.hexdigest()[:40]


def _clean_env(home_dir: Path) -> dict[str, str]:
    env = dict(os.environ)
    for key in list(env.keys()):
        if key in {
            "GIT_DIR",
            "GIT_WORK_TREE",
            "GIT_INDEX_FILE",
            "GIT_COMMON_DIR",
            "GIT_CONFIG_PARAMETERS",
            "GIT_CONFIG_COUNT",
            "PYTHONSAFEPATH",
        } or key.startswith(("GIT_CONFIG_KEY_", "GIT_CONFIG_VALUE_")):
            env.pop(key, None)
    env["HOME"] = str(home_dir)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    return env


def _extract_tar(tar_path: Path, dest_dir: Path) -> None:
    dest_dir.mkdir(parents=True, exist_ok=True)
    with tarfile.open(tar_path, "r") as tf:
        tf.extractall(dest_dir)


def _pack_deterministic_tar(src_dir: Path, dest_tar: Path) -> None:
    dest_tar.parent.mkdir(parents=True, exist_ok=True)
    entries = sorted(src_dir.rglob("*"), key=lambda p: p.relative_to(src_dir).as_posix())
    with tarfile.open(dest_tar, "w") as tf:
        for entry in entries:
            arcname = "./" + entry.relative_to(src_dir).as_posix()
            real_entry = entry.resolve() if entry.is_symlink() and entry.is_file() else entry
            ti = tf.gettarinfo(str(real_entry), arcname=arcname)
            ti.uid = 0
            ti.gid = 0
            ti.uname = ""
            ti.gname = ""
            ti.mtime = 0
            if real_entry.is_file() and not real_entry.is_symlink():
                with real_entry.open("rb") as fh:
                    tf.addfile(ti, fh)
            else:
                tf.addfile(ti)


def _resolve_node_runtime(node_runtime_rlocs: str) -> tuple[Path, Path | None]:
    node_bin: Path | None = None
    npm_path: Path | None = None
    for rloc in node_runtime_rlocs.split():
        resolved = _resolve_tool(rloc)
        name = resolved.name.lower()
        if name in {"node", "node.exe"}:
            node_bin = resolved
        elif "npm" in name:
            npm_path = resolved
    if node_bin is None:
        raise FileNotFoundError(f"Failed to locate node binary in runtime: {node_runtime_rlocs}")
    return node_bin, npm_path


def _link_docs_api_node_modules(esbuild_rlocs: str, work_dir: Path) -> None:
    rf = runfiles.Create()
    if rf is None:
        raise RuntimeError(f"Unable to initialize Bazel runfiles for {esbuild_rlocs}")
    esbuild_rloc = next(
        (
            tok
            for tok in esbuild_rlocs.split()
            if tok.endswith("/node_modules/esbuild") and ".aspect_rules_js" not in tok
        ),
        "",
    )
    if not esbuild_rloc:
        raise FileNotFoundError(f"Failed to locate node_modules/esbuild in: {esbuild_rlocs}")
    resolved = rf.Rlocation(esbuild_rloc)
    if not resolved or not Path(resolved).exists():
        raise FileNotFoundError(f"Failed to resolve runfile: {esbuild_rloc}")
    nm_dir = Path(resolved).parent.resolve()
    dest = work_dir / "docs" / "api" / "node_modules"
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() or dest.is_symlink():
        dest.unlink()
    dest.symlink_to(nm_dir)


def _make_shims(
    tmp_root: Path,
    node_bin: Path | None,
    npm_path: Path | None,
    *,
    include_guide_test_shims: bool = False,
) -> Path:
    shim_dir = tmp_root / "bin"
    shim_dir.mkdir(parents=True, exist_ok=True)
    py_exe = Path(sys.executable).resolve()
    py_shim = shim_dir / "python3"
    if py_shim.exists() or py_shim.is_symlink():
        py_shim.unlink()
    py_shim.symlink_to(py_exe)

    if node_bin is not None and npm_path is not None:
        npm_shim = shim_dir / "npm"
        if npm_shim.exists() or npm_shim.is_symlink():
            npm_shim.unlink()
        if npm_path.suffix == ".js":
            npm_shim.write_text(
                f'#!/bin/sh\nexec "{node_bin}" "{npm_path}" "$@"\n',
                encoding="utf-8",
            )
            npm_shim.chmod(0o755)
        else:
            npm_shim.symlink_to(npm_path)

    if include_guide_test_shims:
        # docs/book/test.py exercises scripts/build-guide-docs.sh's old-Python
        # error path, which requires bash, dirname, and `command -v git` before
        # exiting on the Python version check. Provide minimal shims so PATH
        # never inherits the host environment and host git is never executed.
        for tool_name in ("bash", "dirname"):
            found = shutil.which(tool_name)
            if found:
                dst = shim_dir / tool_name
                if dst.exists() or dst.is_symlink():
                    dst.unlink()
                dst.symlink_to(Path(found).resolve())
        git_stub = shim_dir / "git"
        git_stub.write_text(
            "#!/bin/sh\necho 'git must not be invoked during hermetic docs build/test' >&2\nexit 1\n",
            encoding="utf-8",
        )
        git_stub.chmod(0o755)

    return shim_dir


def _run_checked(cmd: list[str], cwd: Path, env: dict[str, str]) -> None:
    subprocess.run(cmd, cwd=cwd, env=env, check=True)


def _require_rloc(value: str | None, name: str) -> str:
    if not value:
        raise ValueError(f"Missing required tool rlocationpath: {name}")
    return value


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--mode",
        required=True,
        choices=["mermaid-bundle", "guide", "api-reference", "site", "guide-test"],
    )
    parser.add_argument("--output", help="Output tar file path")
    parser.add_argument("--out-js", help="Output mermaid.min.js path")
    parser.add_argument("--out-licenses", help="Output MERMAID-LICENSES.txt path")
    parser.add_argument("--out-meta", help="Output metafile.json path")
    parser.add_argument("--openapi-spec", help="OpenAPI JSON path")
    parser.add_argument("--guide", help="Guide tar path")
    parser.add_argument("--api-reference", help="API reference tar path")
    parser.add_argument("--diagrams", nargs="*", default=[], help="Mermaid bundle files")
    parser.add_argument("--manifest", help="Tab-separated repo_rel<TAB>src_path manifest")
    parser.add_argument("--repo-inputs", nargs="*", default=[], help="Repo-relative input files")
    parser.add_argument(
        "--node-runtime-rlocs",
        default=os.environ.get("SPACE_DOCS_NODE_RUNTIME_RLOCS", ""),
        help="Space-separated rlocationpaths for the Node runtime",
    )
    parser.add_argument(
        "--mdbook-rloc",
        default=os.environ.get("SPACE_DOCS_MDBOOK_RLOC", ""),
        help="rlocationpath for the mdbook binary",
    )
    parser.add_argument(
        "--esbuild-rlocs",
        default=os.environ.get("SPACE_DOCS_ESBUILD_RLOCS", ""),
        help="Space-separated rlocationpaths for node_modules/esbuild",
    )
    args, extra_args = parser.parse_known_args()
    if extra_args and extra_args[0] == "--":
        extra_args = extra_args[1:]

    pairs = _load_input_pairs(args.repo_inputs, args.manifest)

    with tempfile.TemporaryDirectory(prefix="space-docs-") as tmp_str:
        tmp_root = Path(tmp_str)
        work_dir = tmp_root / "repo"
        home_dir = tmp_root / "home"
        home_dir.mkdir(parents=True, exist_ok=True)
        env = _clean_env(home_dir)
        py_bin = Path(sys.executable).resolve()

        if args.mode == "mermaid-bundle":
            node_bin, npm_path = _resolve_node_runtime(
                _require_rloc(args.node_runtime_rlocs, "SPACE_DOCS_NODE_RUNTIME_RLOCS")
            )
            esbuild_rloc = _require_rloc(args.esbuild_rlocs, "SPACE_DOCS_ESBUILD_RLOCS")
            shim_dir = _make_shims(tmp_root, node_bin, npm_path)
            _stage_inputs(work_dir, pairs)
            _link_docs_api_node_modules(esbuild_rloc, work_dir)
            (work_dir / "target" / "docs" / "diagram").mkdir(parents=True, exist_ok=True)
            env["PATH"] = os.pathsep.join([str(shim_dir), str(node_bin.parent), str(py_bin.parent)])
            _run_checked([str(node_bin), "docs/book/bundle-mermaid.mjs"], work_dir, env)
            shutil.copy2(work_dir / "target/docs/diagram/mermaid.min.js", args.out_js)
            shutil.copy2(work_dir / "target/docs/diagram/MERMAID-LICENSES.txt", args.out_licenses)
            shutil.copy2(work_dir / "target/docs/diagram/metafile.json", args.out_meta)
            return 0

        _stage_inputs(work_dir, pairs)
        staged_manifest = tmp_root / "staged-files.txt"
        staged_manifest.write_text(
            "".join(f"{Path(rel).as_posix()}\n" for rel in sorted({rel for rel, _ in pairs})),
            encoding="utf-8",
        )
        commit = _compute_snapshot_commit(pairs)
        env["SPACE_DOCS_COMMIT"] = commit
        env["SPACE_DOCS_BAZEL_STAGED"] = "1"
        env["SPACE_DOCS_STAGED_MANIFEST"] = str(staged_manifest)

        if args.mode == "guide":
            mdbook_bin = _resolve_tool(_require_rloc(args.mdbook_rloc, "SPACE_DOCS_MDBOOK_RLOC"))
            esbuild_rloc = _require_rloc(args.esbuild_rlocs, "SPACE_DOCS_ESBUILD_RLOCS")
            shim_dir = _make_shims(tmp_root, None, None)
            _link_docs_api_node_modules(esbuild_rloc, work_dir)
            diagram_dir = work_dir / "target" / "docs" / "diagram"
            diagram_dir.mkdir(parents=True, exist_ok=True)
            for diag in args.diagrams:
                src = Path(diag).resolve()
                shutil.copy2(src, diagram_dir / src.name)
            env["PATH"] = os.pathsep.join([str(mdbook_bin.parent), str(shim_dir), str(py_bin.parent)])
            _run_checked([str(py_bin), "docs/book/build.py"], work_dir, env)
            _pack_deterministic_tar(work_dir / "target/docs/guide", Path(args.output))
            return 0

        if args.mode == "api-reference":
            node_bin, npm_path = _resolve_node_runtime(
                _require_rloc(args.node_runtime_rlocs, "SPACE_DOCS_NODE_RUNTIME_RLOCS")
            )
            esbuild_rloc = _require_rloc(args.esbuild_rlocs, "SPACE_DOCS_ESBUILD_RLOCS")
            shim_dir = _make_shims(tmp_root, node_bin, npm_path)
            _link_docs_api_node_modules(esbuild_rloc, work_dir)
            env["PATH"] = os.pathsep.join([str(shim_dir), str(node_bin.parent), str(py_bin.parent)])
            _run_checked(
                [str(node_bin), "docs/api/build.mjs", str(Path(args.openapi_spec).resolve())],
                work_dir,
                env,
            )
            _pack_deterministic_tar(work_dir / "target/docs/api", Path(args.output))
            return 0

        if args.mode == "site":
            shim_dir = _make_shims(tmp_root, None, None)
            _extract_tar(Path(args.guide).resolve(), work_dir / "target/docs/guide")
            _extract_tar(Path(args.api_reference).resolve(), work_dir / "target/docs/api")
            env["PATH"] = os.pathsep.join([str(shim_dir), str(py_bin.parent)])
            _run_checked([str(py_bin), "docs/site/build.py", commit], work_dir, env)
            _pack_deterministic_tar(work_dir / "target/docs/site", Path(args.output))
            return 0

        if args.mode == "guide-test":
            mdbook_bin = _resolve_tool(_require_rloc(args.mdbook_rloc, "SPACE_DOCS_MDBOOK_RLOC"))
            node_bin, npm_path = _resolve_node_runtime(
                _require_rloc(args.node_runtime_rlocs, "SPACE_DOCS_NODE_RUNTIME_RLOCS")
            )
            esbuild_rloc = _require_rloc(args.esbuild_rlocs, "SPACE_DOCS_ESBUILD_RLOCS")
            shim_dir = _make_shims(tmp_root, node_bin, npm_path, include_guide_test_shims=True)
            _link_docs_api_node_modules(esbuild_rloc, work_dir)
            guide_dir = work_dir / "target/docs/guide"
            _extract_tar(Path(args.guide).resolve(), guide_dir)
            build_json = guide_dir / "build.json"
            if build_json.is_file():
                guide_commit = json.loads(build_json.read_text(encoding="utf-8")).get("commit")
                if guide_commit:
                    env["SPACE_DOCS_COMMIT"] = guide_commit
            diagram_dir = work_dir / "target" / "docs" / "diagram"
            diagram_dir.mkdir(parents=True, exist_ok=True)
            for diag in args.diagrams:
                src = Path(diag).resolve()
                shutil.copy2(src, diagram_dir / src.name)
            env["PATH"] = os.pathsep.join(
                [
                    str(mdbook_bin.parent),
                    str(node_bin.parent),
                    str(shim_dir),
                    str(py_bin.parent),
                ]
            )
            _run_checked([str(py_bin), "docs/book/test.py", *extra_args], work_dir, env)
            return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
