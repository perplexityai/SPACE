"""Probe packaged Rust entry points in their own runtime filesystems."""

from __future__ import annotations

import hashlib
import os
import re
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

import yaml

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import main_ci_image_parity as parity
import oci_inventory
from verify_oci_image import resolve_runfile


def placements(raw, inventories, entries):
    """Derive launch paths from parity scopes, not a second binary list."""
    if not raw.get("elf_scopes"):
        raise ValueError("no ELF scopes to probe")
    result = {}
    for scope in raw["elf_scopes"]:
        if "runtime" not in scope:
            raise ValueError(f"missing runtime: {scope}")
        rules = parity.elf_rules({"elf_scopes": [scope]}, set(inventories))
        for image, patterns in rules.items():
            files = inventories[image]["files"]
            for path in parity.elf_paths(patterns, files):
                facts = files[path].get("elf") or {}
                if (
                    not facts.get("interpreter")
                    or not int(files[path]["mode"], 8) & 0o111
                ):
                    raise ValueError(f"{image}:{path}: expected executable dynamic ELF")
                if (image, path) in result:
                    raise ValueError(f"{image}:{path}: overlapping runtime scopes")
                if scope["runtime"] == "blocked":
                    diff = parity.Difference(image, "elf-needed", path)
                    if not any(
                        e.status == "open"
                        and e.reason.strip()
                        and e.matches_difference(diff)
                        for e in entries
                    ):
                        raise ValueError(
                            f"{image}:{path}: missing open elf-needed blocker"
                        )
                result[image, path] = scope
    return result


def seed_path(root: Path, directory: str, staged: str, digest: str) -> str:
    path = str(Path(directory) / Path(staged).name)
    binary = root / path.lstrip("/")
    if binary.resolve(strict=True) != binary or not binary.is_file():
        raise ValueError(f"not a regular seed binary: {path}")
    if "sha256:" + hashlib.sha256(binary.read_bytes()).hexdigest() != digest:
        raise ValueError(f"{path} differs from worker staging")
    return path


def probe(runtime: str, path: str, env: dict[str, str], *, seed=False):
    # Podman honors the image's configured user/workdir. The seed runs as
    # container root. Never mount host libraries.
    command = [
        "podman",
        "run",
        "--rm",
        "--timeout=20",
        "--network=none",
        "--read-only",
        "--read-only-tmpfs=false",
        "--cap-drop=all",
        "--cgroups=disabled",
        "--security-opt=no-new-privileges",
        "--http-proxy=false",
        "--env=LD_BIND_NOW=1",
        "--entrypoint=" + path,
        "--rootfs" if seed else "--pull=never",
        runtime,
        "--help",
    ]
    run = subprocess.run(
        command,
        env=env,
        text=True,
        errors="replace",
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=45,
        check=False,
    )
    if run.returncode or not re.search(r"(?im)^\s*usage:\s+\S", run.stdout):
        raise RuntimeError(
            f"{path} --help failed ({run.returncode}): {run.stdout[:1000]}"
        )


def extract_seed(root, seed, debugfs, env):
    result = subprocess.run(
        [str(debugfs), "-R", "rdump / .", str(seed)],
        cwd=root,
        env=env,
        stderr=subprocess.PIPE,
        text=True,
        check=False,
        timeout=90,
    )
    # Rootless extraction cannot chown to the seed's numeric IDs. The
    # invoking uid maps to root in the guest probe. debugfs can return zero
    # on other extraction errors, so check every line before launching.
    ownership = re.compile(
        r"(?:dump_file|rdump): Operation not permitted while changing ownership of \./(?:/.+)?"
    )
    warnings = 0
    errors = []
    for line in result.stderr.splitlines():
        if ownership.fullmatch(line):
            warnings += 1
        elif re.fullmatch(r"debugfs \d+\.\d+\.\d+ \(\d+-[A-Za-z]+-\d{4}\)", line):
            print(line)
        else:
            errors.append(line)
    print(f"Rootless ownership warnings: {warnings}")
    if errors or result.returncode:
        raise RuntimeError(
            f"debugfs failed ({result.returncode}):\n" + "\n".join(errors)
        )


def launch(layouts, inventories, plan, seed, debugfs, tmp, cleanup):
    # The host container runtime needs user namespaces, not runner credentials.
    # Use a fresh rootless store. No cloud variables or registry auth inherited.
    home = tmp / "home"
    runtime_dir = tmp / "run"
    home.mkdir(mode=0o700)
    runtime_dir.mkdir(mode=0o700)
    env = {
        "HOME": str(home),
        "XDG_DATA_HOME": str(home),
        "XDG_CONFIG_HOME": str(home),
        "XDG_RUNTIME_DIR": str(runtime_dir),
        "PATH": os.defpath,
    }
    root = tmp / "seed"
    root.mkdir()
    start = time.monotonic()
    extract_seed(root, seed, debugfs, env)
    print(f"Seed extraction: {time.monotonic() - start:.3f}s")
    loaded = {}
    for (image, path), scope in sorted(plan.items()):
        runtime = scope["runtime"]
        if runtime == "blocked":
            print(f"BLOCKED {image}:{path}: {scope['reason']}")
            continue
        if runtime == "image" and image not in loaded:
            # Read the OCI layout directly, without building an OCITarball,
            # consulting a registry or mutating the host Docker daemon.
            start = time.monotonic()
            ref = subprocess.check_output(
                ["podman", "pull", "--quiet", "oci:" + str(layouts[image])],
                env=env,
                text=True,
                timeout=180,
            ).strip()
            if not re.fullmatch(r"(sha256:)?[0-9a-f]{64}", ref):
                raise ValueError(f"unexpected local image ID: {ref}")
            loaded[image] = ref
            print(f"Import {image}: {time.monotonic() - start:.3f}s")
            # Let the rootless runtime remove layers owned by subordinate
            # uids before TemporaryDirectory removes the test store.
            cleanup.callback(
                subprocess.run,
                ["podman", "image", "rm", ref],
                env=env,
                timeout=60,
                check=True,
            )
        if runtime == "seed":
            digest = inventories[image]["files"][path]["sha256"]
            path = seed_path(root, scope["directory"], path, digest)
            ref = str(root)
        else:
            ref = loaded[image]
        start = time.monotonic()
        probe(ref, path, env, seed=runtime == "seed")
        print(
            f"Probe {image} {runtime}:{path}: {time.monotonic() - start:.3f}s",
            flush=True,
        )


def main(policy, seed, debugfs, *images):
    raw = yaml.safe_load(resolve_runfile(policy).read_text())
    layouts = {
        name: resolve_runfile(location, expect_dir=True).absolute()
        for name, location in (arg.split("=", 1) for arg in images)
    }
    rules = parity.elf_rules(raw, set(layouts))
    entries = parity.load_differences(raw, set(layouts), policy)
    start = time.monotonic()
    inventories = {k: oci_inventory.inventory(layouts[k]) for k in rules}
    print(f"Inventories: {time.monotonic() - start:.3f}s")
    plan = placements(raw, inventories, entries)
    if os.geteuid() == 0:
        raise RuntimeError("the host runtime must run rootless")
    with (
        tempfile.TemporaryDirectory(dir=os.environ["TEST_TMPDIR"]) as tmp,
        ExitStack() as cleanup,
    ):
        launch(
            layouts,
            inventories,
            plan,
            resolve_runfile(seed).absolute(),
            resolve_runfile(debugfs).absolute(),
            Path(tmp).resolve(),
            cleanup,
        )


if __name__ == "__main__":
    main(*sys.argv[1:])
