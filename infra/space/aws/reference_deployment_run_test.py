"""Hermetic behavioral tests for the Bazel-native reference-deployment runners.

Verifies without cloud access that the runnable Terraform and script targets:
1. Resolve pinned Bazel binaries rather than host PATH tools.
2. Execute inside the expected reference Terraform root directories.
3. Forward init, plan, apply, and verify arguments verbatim (preserving quoting).
4. Execute cleanly end-to-end and propagate non-zero exit codes (such as
   `terraform plan -detailed-exitcode` returning 2).
"""

import argparse
import os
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


def _run_target(
    binary: Path,
    workspace: Path,
    args: list[str],
    *,
    dry_run: bool = False,
) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["BUILD_WORKSPACE_DIRECTORY"] = str(workspace)
    if dry_run:
        env["IAC_RUN_DRY_RUN"] = "1"
    else:
        env.pop("IAC_RUN_DRY_RUN", None)
    # Strip host PATH to prove resolution does not rely on host tools.
    env["PATH"] = "/usr/bin:/bin"
    return subprocess.run(
        [str(binary), *args],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def _run_dry(binary: Path, workspace: Path, args: list[str]) -> dict[str, list[str]]:
    result = _run_target(binary, workspace, args, dry_run=True)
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
        raise AssertionError(
            f"{name} resolved to host PATH instead of Bazel runfiles: {path}"
        )


def _check_terraform_targets(
    cluster_bin: Path,
    addons_bin: Path,
    workspace: Path,
    expected_tf_version: str,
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
        "-var=cluster_name=test-cluster",
    ]
    out = _run_dry(addons_bin, workspace, addons_plan_args)
    assert out["ARG"] == addons_plan_args, out
    tools = _parse_tools(out["TOOL"])
    _assert_pinned_executable(tools["terraform"], "terraform")

    # Live offline execution: pinned Terraform matches .terraform-version.
    ver = _run_target(cluster_bin, workspace, ["version"])
    assert ver.returncode == 0, (ver.stdout, ver.stderr)
    assert f"Terraform v{expected_tf_version}" in ver.stdout, (
        expected_tf_version,
        ver.stdout,
    )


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

    # Live execution: verify working directory, PATH tool pinning, and exit-code forwarding.
    live = _run_target(verify_bin, workspace, ["metrics-server"])
    assert live.returncode == 2, (live.returncode, live.stdout, live.stderr)
    lines = dict(line.split("=", 1) for line in live.stdout.splitlines())
    assert lines["CWD"] == str(workspace / "infra/space/aws/reference/addons"), lines
    assert lines["ARG"] == "metrics-server", lines
    for tool_key in ("TERRAFORM", "JQ", "KUBECTL"):
        assert "iac-run-bin." in lines[tool_key], lines


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cluster-terraform", required=True)
    parser.add_argument("--addons-terraform", required=True)
    parser.add_argument("--terraform-version", required=True)
    parser.add_argument("--cluster-check-nodes")
    parser.add_argument("--addons-verify")
    args = parser.parse_args(argv)

    rf = runfiles.Create()
    cluster_bin = _resolve(rf, args.cluster_terraform)
    addons_bin = _resolve(rf, args.addons_terraform)
    expected_tf_version = (
        _resolve(rf, args.terraform_version).read_text(encoding="utf-8").strip()
    )
    assert expected_tf_version, "reference/.terraform-version must not be empty"

    with tempfile.TemporaryDirectory() as tmp:
        workspace = Path(tmp)
        cluster_dir = workspace / "infra/space/aws/reference/cluster"
        addons_dir = workspace / "infra/space/aws/reference/addons"
        cluster_dir.mkdir(parents=True)
        addons_dir.mkdir(parents=True)
        (cluster_dir / "check-nodes.sh").write_text(
            "#!/usr/bin/env bash\nexit 0\n", encoding="utf-8"
        )
        (cluster_dir / "check-nodes.sh").chmod(0o755)
        (addons_dir / "verify.sh").write_text(
            "#!/usr/bin/env bash\n"
            'printf "CWD=%s\\nARG=%s\\nTERRAFORM=%s\\nJQ=%s\\nKUBECTL=%s\\n" '
            '"$PWD" "$1" "$(command -v terraform)" "$(command -v jq)" "$(command -v kubectl)"\n'
            "exit 2\n",
            encoding="utf-8",
        )
        (addons_dir / "verify.sh").chmod(0o755)

        _check_terraform_targets(
            cluster_bin, addons_bin, workspace, expected_tf_version
        )
        if args.cluster_check_nodes and args.addons_verify:
            _check_script_targets(
                _resolve(rf, args.cluster_check_nodes),
                _resolve(rf, args.addons_verify),
                workspace,
            )

    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
