"""Hermetic tests for the Bazel-native reference-deployment run targets.

Verifies without cloud access that:
1. The runnable Terraform and script targets resolve pinned Bazel binaries,
   target the exact reference working directories, and forward the workflow's
   init/plan/apply/verify arguments verbatim.
2. .github/workflows/reference-deployment.yml invokes those Bazel targets in
   its apply and addons jobs and no longer downloads or invokes bare Terraform.
"""

import argparse
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

from python.runfiles import runfiles


def _resolve(rf: runfiles.Runfiles, key: str) -> Path:
    path = rf.Rlocation(key)
    if path is None or not os.path.exists(path):
        raise AssertionError(f"cannot resolve runfile: {key}")
    return Path(path)


def _run_dry(binary: Path, workspace: Path, args: list[str]) -> dict[str, list[str]]:
    env = os.environ.copy()
    env["BUILD_WORKSPACE_DIRECTORY"] = str(workspace)
    env["IAC_RUN_DRY_RUN"] = "1"
    # Strip host PATH to prove resolution does not rely on host tools.
    env["PATH"] = "/usr/bin:/bin"
    result = subprocess.run(
        [str(binary), *args],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        raise AssertionError(
            f"{binary} failed ({result.returncode}):\nstdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
    parsed: dict[str, list[str]] = {}
    for line in result.stdout.splitlines():
        key, sep, value = line.partition("=")
        if not sep:
            raise AssertionError(f"unexpected dry-run output line: {line!r}")
        parsed.setdefault(key, []).append(value)
    return parsed


def _parse_tools(entries: list[str]) -> dict[str, Path]:
    tools: dict[str, Path] = {}
    for entry in entries:
        name, sep, path = entry.partition("=")
        if not sep:
            raise AssertionError(f"malformed TOOL line: {entry!r}")
        tools[name] = Path(path)
    return tools


def _assert_pinned_executable(path: Path, name: str) -> None:
    if not path.is_file() or not os.access(path, os.X_OK):
        raise AssertionError(f"resolved {name} is not executable: {path}")
    if str(path).startswith(("/usr/bin/", "/usr/local/bin/", "/bin/")):
        raise AssertionError(f"{name} resolved to host PATH instead of Bazel runfiles: {path}")


def _check_terraform_targets(
    cluster_bin: Path, addons_bin: Path, workspace: Path
) -> None:
    cluster_plan_args = [
        "plan",
        "-detailed-exitcode",
        "-out=tfplan",
        "-var=region=us-east-1",
        '-var=availability_zones=["us-east-1a","us-east-1b"]',
    ]
    out = _run_dry(cluster_bin, workspace, cluster_plan_args)
    assert out["MODE"] == ["terraform"], out
    assert out["ROOT_DIR"] == ["infra/space/aws/reference/cluster"], out
    assert out["WORK_DIR"] == [str(workspace / "infra/space/aws/reference/cluster")], out
    assert out["ARG"] == cluster_plan_args, out
    tools = _parse_tools(out["TOOL"])
    assert set(tools) == {"terraform"}, tools
    _assert_pinned_executable(tools["terraform"], "terraform")
    assert out["EXEC"] == [str(tools["terraform"])], out

    addons_init_args = [
        "init",
        "-lockfile=readonly",
        "-backend-config=bucket=test-state-bucket",
        "-backend-config=region=us-east-1",
    ]
    out = _run_dry(addons_bin, workspace, addons_init_args)
    assert out["MODE"] == ["terraform"], out
    assert out["ROOT_DIR"] == ["infra/space/aws/reference/addons"], out
    assert out["WORK_DIR"] == [str(workspace / "infra/space/aws/reference/addons")], out
    assert out["ARG"] == addons_init_args, out

    addons_plan_args = [
        "plan",
        "-detailed-exitcode",
        "-out=tfplan",
        "-var=region=us-east-1",
        "-var=cluster_name=space-reference",
    ]
    out = _run_dry(addons_bin, workspace, addons_plan_args)
    assert out["ARG"] == addons_plan_args, out
    tools = _parse_tools(out["TOOL"])
    _assert_pinned_executable(tools["terraform"], "terraform")


def _check_script_targets(
    check_nodes_bin: Path, verify_bin: Path, workspace: Path
) -> None:
    out = _run_dry(check_nodes_bin, workspace, [])
    assert out["MODE"] == ["script"], out
    assert out["ROOT_DIR"] == ["infra/space/aws/reference/cluster"], out
    expected_work = workspace / "infra/space/aws/reference/cluster"
    assert out["WORK_DIR"] == [str(expected_work)], out
    assert out["EXEC"] == [str(expected_work / "check-nodes.sh")], out
    tools = _parse_tools(out["TOOL"])
    assert set(tools) == {"jq", "kubectl", "terraform"}, tools
    for name, path in tools.items():
        _assert_pinned_executable(path, name)

    for addon in ("metrics-server", "postgresql", "valkey"):
        out = _run_dry(verify_bin, workspace, [addon])
        assert out["MODE"] == ["script"], out
        assert out["ROOT_DIR"] == ["infra/space/aws/reference/addons"], out
        expected_work = workspace / "infra/space/aws/reference/addons"
        assert out["WORK_DIR"] == [str(expected_work)], out
        assert out["EXEC"] == [str(expected_work / "verify.sh")], out
        assert out["ARG"] == [addon], out
        tools = _parse_tools(out["TOOL"])
        assert set(tools) == {"jq", "kubectl", "terraform"}, tools
        for name, path in tools.items():
            _assert_pinned_executable(path, name)


def _check_workflow(workflow_path: Path) -> None:
    text = workflow_path.read_text(encoding="utf-8")
    jobs_start = text.index("\njobs:\n")
    jobs_text = text[jobs_start:]

    required_targets = (
        "//infra/space/aws:reference_cluster_terraform",
        "//infra/space/aws:reference_cluster_check_nodes",
        "//infra/space/aws:reference_addons_terraform",
        "//infra/space/aws:reference_addons_verify",
    )
    for target in required_targets:
        if target not in jobs_text:
            raise AssertionError(f"workflow jobs do not invoke {target}")

    for forbidden in ("tfswitch-lite.sh", "ensure-uv.sh"):
        if forbidden in jobs_text:
            raise AssertionError(f"workflow jobs must not invoke {forbidden}")

    if re.search(r"^\s+terraform\s+", jobs_text, re.MULTILINE):
        raise AssertionError("workflow jobs must not invoke bare terraform")

    if jobs_text.count("./.github/actions/setup-buildbuddy") < 3:
        raise AssertionError(
            "expected setup-buildbuddy in validate, apply, and addons jobs"
        )


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cluster-terraform", required=True)
    parser.add_argument("--addons-terraform", required=True)
    parser.add_argument("--workflow", required=True)
    parser.add_argument("--cluster-check-nodes")
    parser.add_argument("--addons-verify")
    args = parser.parse_args(argv)

    rf = runfiles.Create()
    cluster_bin = _resolve(rf, args.cluster_terraform)
    addons_bin = _resolve(rf, args.addons_terraform)
    workflow_path = _resolve(rf, args.workflow)

    with tempfile.TemporaryDirectory() as tmp:
        workspace = Path(tmp)
        cluster_dir = workspace / "infra/space/aws/reference/cluster"
        addons_dir = workspace / "infra/space/aws/reference/addons"
        cluster_dir.mkdir(parents=True)
        addons_dir.mkdir(parents=True)
        for script_path in (cluster_dir / "check-nodes.sh", addons_dir / "verify.sh"):
            script_path.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
            script_path.chmod(0o755)

        _check_terraform_targets(cluster_bin, addons_bin, workspace)
        if args.cluster_check_nodes and args.addons_verify:
            _check_script_targets(
                _resolve(rf, args.cluster_check_nodes),
                _resolve(rf, args.addons_verify),
                workspace,
            )

    _check_workflow(workflow_path)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
