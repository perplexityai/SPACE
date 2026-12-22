"""Fail when MODULE.bazel's Rust toolchain is older than Cargo.toml's rust-version."""

import re
import sys
import tomllib
from pathlib import Path

from python.runfiles import runfiles

rf = runfiles.Create()
module, cargo = (Path(rf.Rlocation(key)).read_text() for key in sys.argv[1:3])
module = re.sub(r"#[^\n]*", "", module)
pins = re.findall(r'rust\.toolchain\([^)]*?\bversion = "([0-9.]+)"', module)
floor = tomllib.loads(cargo)["workspace"]["package"]["rust-version"]
versions = [tuple(map(int, v.split("."))) for v in [*pins, floor]]
if len(pins) != 1 or versions[0] < versions[1]:
    sys.exit(f"MODULE.bazel Rust toolchain {pins} is not one version >= {floor}")
