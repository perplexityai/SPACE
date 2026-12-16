"""Minimal pytest entrypoint for Bazel space_py_test targets."""

import json
import os
from pathlib import Path
import sys
import pytest


def _prepend_system_tools_path(runfiles_root: Path) -> None:
    raw = os.environ.pop("SPACE_BAZEL_SYSTEM_TOOLS_PATH", "")
    if not raw:
        return
    tool_dirs = [str(runfiles_root / rel) for rel in raw.split(":") if rel]
    if not tool_dirs:
        return
    existing = os.environ.get("PATH", "")
    os.environ["PATH"] = os.pathsep.join(tool_dirs + ([existing] if existing else []))


def _export_postgres_url() -> None:
    """Point the tests at the Postgres `space_py_test` started for them.

    `rules_itest` reports the port it assigned to each service in
    ASSIGNED_PORTS. The tests read the variable ci/scripts/run-python-tests.sh
    sets for the same purpose.
    """
    label = os.environ.pop("SPACE_ITEST_POSTGRES_LABEL", "")
    if not label:
        return
    assigned = json.loads(os.environ.get("ASSIGNED_PORTS") or "{}")
    ports = [port for name, port in assigned.items() if name.endswith(label)]
    if len(ports) != 1:
        raise SystemExit(f"expected one port for {label} in ASSIGNED_PORTS, got {assigned}")
    os.environ["PRUNE_CLUSTER_ARTIFACTS_TEST_DATABASE_URL"] = (
        f"postgres://postgres@127.0.0.1:{ports[0]}/postgres"
    )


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

    cwd = Path.cwd().resolve()
    test_srcdir = os.environ.get("TEST_SRCDIR")
    test_workspace = os.environ.get("TEST_WORKSPACE")
    runfiles_root = (
        Path(test_srcdir) / test_workspace
        if test_srcdir and test_workspace
        else cwd
    )
    _prepend_system_tools_path(runfiles_root)
    _export_postgres_url()

    if str(cwd) not in sys.path:
        sys.path.insert(0, str(cwd))

    pytest_args = [
        "-c",
        "/dev/null",
        "-p",
        "no:cacheprovider",
        "--rootdir",
        str(cwd),
        "-ra",
        "--strict-config",
        "--strict-markers",
    ]
    xml_output = os.environ.get("XML_OUTPUT_FILE")
    if xml_output:
        pytest_args.append(f"--junitxml={xml_output}")

    return pytest.main([*pytest_args, *sys.argv[1:]])


if __name__ == "__main__":
    raise SystemExit(main())
