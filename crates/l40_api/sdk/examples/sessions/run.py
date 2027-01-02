"""Build the three guests and run the SDK session examples from a SPACE checkout."""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
GUESTS = ("rust", "js", "python")


def build_guests(out):
    for name in ("worker.wit", "worker.js", "worker.py", "session.py"):
        shutil.copy(HERE / name, out)
    target = ROOT / "target" / "session-guests"
    args = [
        "--locked",
        "--manifest-path",
        HERE / "rust/Cargo.toml",
        "--target-dir",
        target,
    ]
    subprocess.run(
        [
            "cargo",
            "build",
            *args,
            "--release",
            "--lib",
            "--target",
            "wasm32-unknown-unknown",
        ],
        cwd=ROOT,
        check=True,
    )
    module = target / "wasm32-unknown-unknown/release/order_worker.wasm"
    subprocess.run(
        ["cargo", "run", *args, "--bin", "pack", "--", module, out / "rust.wasm"],
        cwd=ROOT,
        check=True,
    )
    subprocess.run(
        [
            "pnpm",
            "dlx",
            "componentize-qjs@0.4.5",
            "--sync",
            "--stub-wasi",
            "-w",
            "worker.wit",
            "-j",
            "worker.js",
            "-o",
            "js.wasm",
        ],
        cwd=out,
        check=True,
    )
    subprocess.run(
        [
            "uv",
            "tool",
            "run",
            "--from",
            "componentize-py==0.26.0",
            "componentize-py",
            "-d",
            "worker.wit",
            "-w",
            "worker",
            "componentize",
            "--stub-wasi",
            "worker",
            "-o",
            "python.wasm",
        ],
        cwd=out,
        check=True,
    )


def build_host():
    # Run the test binary directly: one fresh process for each memory sample series.
    result = subprocess.run(
        [
            "cargo",
            "test",
            "--locked",
            "--release",
            "-p",
            "pplx-space-sdk",
            "--lib",
            "--no-run",
            "--message-format=json-render-diagnostics",
        ],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        text=True,
        check=True,
    )
    (host,) = [
        msg["executable"]
        for msg in map(json.loads, result.stdout.splitlines())
        if msg.get("executable") and msg["target"]["name"] == "pplx_space_sdk"
    ]
    return host


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bench",
        action="store_true",
        help="Linux: include 300-session runs (requires over 4 GiB free)",
    )
    parser.add_argument(
        "--small-pages",
        action="store_true",
        help="also measure density with transparent huge pages disabled",
    )
    args = parser.parse_args()
    if args.small_pages and not args.bench:
        parser.error("--small-pages requires --bench")
    if args.bench and not Path("/proc/self/smaps_rollup").is_file():
        parser.error("--bench needs Linux with /proc/self/smaps_rollup")

    with tempfile.TemporaryDirectory() as directory:
        out = Path(directory)
        build_guests(out)
        host = build_host()

        def run(guest, scenario, *prefix):
            label = " (small pages)" if prefix else ""
            print(f"\n{guest}: {scenario}{label}", flush=True)
            env = dict(
                os.environ,
                SPACE_SDK_GUEST=str(out / f"{guest}.wasm"),
                SPACE_SDK_SCENARIO=scenario,
            )
            result = subprocess.run(
                [
                    *prefix,
                    host,
                    "tests::sessions::run",
                    "--exact",
                    "--ignored",
                    "--nocapture",
                ],
                env=env,
                text=True,
                stdout=subprocess.PIPE,
                check=False,
            )
            print(result.stdout, flush=True)
            result.check_returncode()
            if "zero live sessions" not in result.stdout:
                raise RuntimeError("session checks did not run")
            if re.search(r"\bswap=[1-9]", result.stdout):
                print(
                    "Warning: swap in use. Repeat with more RAM before comparing PSS."
                )

        for guest in GUESTS:
            run(guest, "demo")
        if not args.bench:
            return
        print("\nnative Python (no isolation or TLS)", flush=True)
        subprocess.run([sys.executable, "-E", "-B", HERE / "native.py"], check=True)
        for guest in GUESTS:
            run(guest, "density")
        run("python", "bounded")
        run("python", "copy")
        if args.small_pages:
            wrapper = out / "small-pages"
            subprocess.run(["cc", HERE / "small-pages.c", "-o", wrapper], check=True)
            for guest in GUESTS:
                run(guest, "density", wrapper)


if __name__ == "__main__":
    main()
