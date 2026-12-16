#!/usr/bin/env python3
"""Check the Python SDK that the pinned OpenAPI Generator makes from the stable OpenAPI document.

The generator must not have logged an error, every module of the generated
package must compile, and its API class must have exactly the release
operations. The arguments are the rlocation paths of `//bazel:stable_python_sdk`:
the generated SDK directory and the generator's two logs.
"""

from __future__ import annotations

import ast
from pathlib import Path
import sys

from python.runfiles import Runfiles

RELEASE_OPERATIONS = {
    "create_command",
    "create_sandbox",
    "delete_sandbox",
    "get_operation",
    "get_process",
    "get_sandbox",
    "kill_process",
    "list_processes",
    "list_sandboxes",
    "pause_sandbox",
    "set_sandbox_timeout",
    "signal_process",
    "stream_session_events",
    "suspend_sandbox",
    "wake_sandbox",
}
# The variants the generator adds beside each operation.
VARIANT_SUFFIXES = ("_with_http_info", "_without_preload_content")


def resolve_runfiles(rlocation_paths: list[str]) -> list[Path]:
    runfiles = Runfiles.Create()
    if runfiles is None:
        raise FileNotFoundError("failed to initialize Bazel runfiles")
    resolved = []
    for rlocation_path in rlocation_paths:
        path = runfiles.Rlocation(rlocation_path)
        if not path or not Path(path).exists():
            raise FileNotFoundError(f"failed to resolve Bazel runfile '{rlocation_path}'")
        resolved.append(Path(path))
    return resolved


def generator_errors(logs: list[Path]) -> list[str]:
    return [
        f"{log.name}: {line}"
        for log in logs
        for line in log.read_text(encoding="utf-8", errors="replace").splitlines()
        if line.startswith("[main] ERROR ")
    ]


def compile_errors(package: Path) -> list[str]:
    errors = []
    for source in sorted(package.rglob("*.py")):
        try:
            compile(source.read_text(encoding="utf-8"), str(source), "exec")
        except SyntaxError as error:
            errors.append(f"{source.relative_to(package.parent)}: {error}")
    return errors


def generated_operations(default_api: Path) -> set[str]:
    module = ast.parse(default_api.read_text(encoding="utf-8"))
    api = next(
        node
        for node in module.body
        if isinstance(node, ast.ClassDef) and node.name == "DefaultApi"
    )
    return {
        node.name
        for node in api.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and not node.name.startswith("_")
        and not node.name.endswith(VARIANT_SUFFIXES)
    }


def main(rlocation_paths: list[str]) -> int:
    outputs = resolve_runfiles(rlocation_paths)
    sdks = [path for path in outputs if path.is_dir()]
    logs = [path for path in outputs if path.is_file()]
    if len(sdks) != 1 or len(logs) != 2:
        print(
            f"ERROR: expected one SDK directory and two generator logs, got {rlocation_paths}",
            file=sys.stderr,
        )
        return 1
    package = sdks[0] / "openapi_client"

    errors = generator_errors(logs)
    if not (package / "api" / "default_api.py").is_file():
        errors.append("the generator wrote no openapi_client/api/default_api.py")
    else:
        errors.extend(compile_errors(package))
        generated = generated_operations(package / "api" / "default_api.py")
        if generated != RELEASE_OPERATIONS:
            errors.append(
                "generated SDK operation mismatch: "
                f"missing={sorted(RELEASE_OPERATIONS - generated)}, "
                f"unexpected={sorted(generated - RELEASE_OPERATIONS)}"
            )

    if errors:
        print("ERROR: the stable OpenAPI document did not generate a conforming Python SDK:", file=sys.stderr)
        for error in errors:
            print(f"  - {error}", file=sys.stderr)
        return 1
    print(
        "The stable OpenAPI document generated a compilable Python SDK with all "
        f"{len(RELEASE_OPERATIONS)} release operations"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
