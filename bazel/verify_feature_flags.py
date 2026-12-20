"""Check that the provider example executes with the vendor SDKs disabled."""

import re
import subprocess
import sys
import tomllib
from pathlib import Path

from python.runfiles import runfiles


def main() -> None:
    files = runfiles.Create()
    runner, manifest = (files.Rlocation(arg) for arg in sys.argv[1:])
    # The Bazel feature variants trim deps explicitly. Reject Cargo drift that
    # could otherwise leave the Bazel checks green for the wrong feature set.
    cargo = tomllib.loads(Path(manifest).read_text(encoding="utf-8"))
    if cargo["features"]["default"] != ["openfeature"]:
        raise SystemExit("update the default feature-flags variant to match Cargo")
    # Only direct, vendor-neutral dependencies may be enabled by default.
    # A feature alias could transitively bring in a provider as well.
    if set(cargo["features"]["openfeature"]) != {
        "dep:open-feature",
        "dep:tokio",
        "dep:thiserror",
    }:
        raise SystemExit("review the openfeature dependency set for provider drift")
    for name in ("open-feature", "open-feature-flagd"):
        if not cargo["dependencies"][name].get("optional"):
            raise SystemExit(f"{name} must remain optional")

    result = subprocess.run([runner], stdout=subprocess.PIPE, text=True, check=False)
    print(result.stdout, end="")
    result.check_returncode()
    # Method examples do not count. no_run and should_panic have an extra
    # qualifier before the result; ignore reports 'ignored' rather than 'ok'.
    outcomes = re.findall(
        r"^test (?:.*/)?crates/l10_foundation/feature/flags/src/lib\.rs - \(line \d+\)(.*)$",
        result.stdout,
        re.MULTILINE,
    )
    if not outcomes or any(outcome != " ... ok" for outcome in outcomes):
        raise SystemExit("every SDK-free crate-level example must run and pass")


if __name__ == "__main__":
    main()
