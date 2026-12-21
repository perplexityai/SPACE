"""Probe packaged binaries and commands in their own runtime filesystems."""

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

import verify_oci_image as oci


def check_coverage(raw, layouts, commands):
    """Every image must run a probe or be explicitly exempted."""
    probed = {p["image"] for p in raw["placements"] if p["runtime"] == "image"}
    probed.update(item["image"] for item in commands)
    payload = set(raw["payload_only"])
    missing = layouts.keys() - probed - payload
    unknown = (probed | payload) - layouts.keys()
    overlap = probed & payload
    if missing or unknown or overlap:
        raise ValueError(
            f"image coverage: untested={sorted(missing)}, "
            f"unknown={sorted(unknown)}, also payload-only={sorted(overlap)}"
        )


def placements(raw, layouts):
    """Check explicit coverage in the final layout, including new binaries."""
    plan = {}
    files = {}
    for scope in raw["placements"]:
        image = scope["image"]
        runtime = scope["runtime"]
        if runtime not in {"image", "seed", "payload"}:
            raise ValueError(f"unknown runtime: {scope}")
        if runtime == "seed":
            destination = Path(scope["destination"])
            if not destination.is_absolute() or ".." in destination.parts:
                raise ValueError(f"unsafe seed destination: {destination}")
        if image not in files:
            _, layers = oci.load_oci_image(layouts[image], "linux/amd64")
            files[image] = oci.replay_layers(layers)
        directory = Path(scope["directory"])
        names = scope["binaries"]
        pattern = re.compile(scope["pattern"])
        found = {
            Path(path).name
            for path in files[image]
            if Path(path).parent == directory and pattern.fullmatch(Path(path).name)
        }
        if not names or set(names) != found or len(names) != len(found):
            raise ValueError(
                f"{image}:{directory}: expected {names}, found {sorted(found)}"
            )
        for name in names:
            path = str(directory / name)
            entry = files[image][path]
            if entry.kind != "file" or not entry.mode & 0o111 or (image, path) in plan:
                raise ValueError(f"{image}:{path}: duplicate or not an executable file")
            plan[image, path] = (scope, entry)
    if not plan:
        raise ValueError("empty startup plan")
    return plan


def seed_path(root: Path, directory: str, staged: str, digest: str) -> str:
    path = str(Path(directory) / Path(staged).name)
    binary = root / path.lstrip("/")
    if binary.resolve(strict=True) != binary or not binary.is_file():
        raise ValueError(f"not a regular seed binary: {path}")
    if hashlib.sha256(binary.read_bytes()).hexdigest() != digest:
        raise ValueError(f"{path} differs from worker staging")
    return path


def command_probes(raw, layouts):
    items = raw["command_probes"]
    if not isinstance(items, list) or not items:
        raise ValueError("expected a nonempty command_probes list")
    required = {"image", "argv", "exit_code", "output_regex"}
    overrides = {"entrypoint", "workdir", "user"}
    for item in items:
        if (
            not isinstance(item, dict)
            or not required <= item.keys() <= required | overrides | {"scratch_tmp"}
            or not isinstance(item.get("scratch_tmp", False), bool)
            or item["image"] not in layouts
            or not isinstance(item["argv"], list)
            or not all(isinstance(arg, str) for arg in item["argv"])
            or type(item["exit_code"]) is not int
            or not 0 <= item["exit_code"] < 125
            or not all(
                isinstance(item[key], str) and item[key].strip()
                for key in {"output_regex"} | (overrides & item.keys())
            )
        ):
            raise ValueError(f"invalid command probe: {item}")
        re.compile(item["output_regex"])
    return items


def probe(
    runtime,
    env,
    *,
    argv,
    exit_code,
    output_regex,
    entrypoint=None,
    workdir=None,
    user=None,
    scratch_tmp=False,
    seed=False,
):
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
    ]
    if scratch_tmp:
        # Private, bounded scratch space only; never mount a host directory.
        command.append("--tmpfs=/tmp:rw,nosuid,nodev,noexec,size=1m,mode=1777")
    for flag, value in (
        ("entrypoint", entrypoint),
        ("workdir", workdir),
        ("user", user),
    ):
        if value is not None:
            command.append(f"--{flag}={value}")
    command.extend(["--rootfs" if seed else "--pull=never", runtime, *argv])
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
    if run.returncode != exit_code or not re.search(output_regex, run.stdout):
        output = run.stdout
        if len(output) > 2000:
            output = output[:1000] + "\n...\n" + output[-1000:]
        raise RuntimeError(
            f"{entrypoint or runtime} {argv}: expected {exit_code} and {output_regex!r}, "
            f"got {run.returncode}: {output}"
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


def launch(layouts, plan, commands, seed, debugfs, tmp, cleanup):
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

    def image_ref(image):
        if image not in loaded:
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
        return loaded[image]

    for (image, path), (scope, entry) in sorted(plan.items()):
        runtime = scope["runtime"]
        if runtime == "payload":
            print(f"Payload only (not launched): {image}:{path}")
            continue
        if runtime == "seed":
            digest = hashlib.sha256(oci.read_entry_bytes(entry)).hexdigest()
            path = seed_path(root, scope["destination"], path, digest)
            ref = str(root)
        else:
            ref = image_ref(image)
        start = time.monotonic()
        probe(
            ref,
            env,
            entrypoint=path,
            argv=["--help"],
            seed=runtime == "seed",
            exit_code=0,
            output_regex=r"(?im)^\s*usage:\s+\S",
        )
        print(
            f"Probe {image} {runtime}:{path}: {time.monotonic() - start:.3f}s",
            flush=True,
        )
    failures = []
    for item in commands:
        options = item.copy()
        image = options.pop("image")
        ref = image_ref(image)
        start = time.monotonic()
        print(f"Command {image}: {options}", flush=True)
        try:
            probe(ref, env, **options)
        except (RuntimeError, subprocess.TimeoutExpired) as exc:
            failures.append(f"{image}: {exc}")
        print(f"Command elapsed: {time.monotonic() - start:.3f}s")
    if failures:
        raise RuntimeError("Command probes failed:\n" + "\n".join(failures))


def main(policy, seed, debugfs, *images):
    raw = yaml.safe_load(oci.resolve_runfile(policy).read_text())
    layouts = {
        name: oci.resolve_runfile(location, expect_dir=True).absolute()
        for name, location in (arg.split("=", 1) for arg in images)
    }
    commands = command_probes(raw, layouts)
    check_coverage(raw, layouts, commands)
    plan = placements(raw, layouts)
    if os.geteuid() == 0:
        raise RuntimeError("the host runtime must run rootless")
    with (
        tempfile.TemporaryDirectory(dir=os.environ["TEST_TMPDIR"]) as tmp,
        ExitStack() as cleanup,
    ):
        launch(
            layouts,
            plan,
            commands,
            oci.resolve_runfile(seed).absolute(),
            oci.resolve_runfile(debugfs).absolute(),
            Path(tmp).resolve(),
            cleanup,
        )


if __name__ == "__main__":
    main(*sys.argv[1:])
