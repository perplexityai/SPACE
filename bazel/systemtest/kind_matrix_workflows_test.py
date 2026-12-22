"""The Kind workflows' matrices match bazel/systemtest/kind_matrix.bzl.

GitHub expands a job matrix before any step runs, so the workflows list the
shards and scenarios literally. Each list entry names a generated Bazel target;
an entry Bazel does not generate fails its job, and a target no entry names
never runs in CI.
"""

import json
import os
import re
from pathlib import Path

import yaml
from python.runfiles import runfiles

_RUNFILES = runfiles.Create()


def _rlocation(path: str) -> Path:
    resolved = _RUNFILES.Rlocation(path)
    assert resolved, f"{path} is not in the test's runfiles"
    return Path(resolved)


def _matrix() -> dict:
    return json.loads(_rlocation(os.environ["KIND_MATRIX_RLOCATION"]).read_text())


def _workflow(name: str) -> dict:
    for path in os.environ["BAZEL_CI_CONFIG_RLOCATIONS"].split():
        if path.endswith(f"/.github/workflows/{name}"):
            return yaml.safe_load(_rlocation(path).read_text())
    raise AssertionError(f"{name} is not part of //:bazel_ci_config")


def _job(workflow: str, job: str) -> dict:
    return _workflow(workflow)["jobs"][job]


def _run_scripts(job: dict) -> str:
    return "\n".join(step.get("run", "") for step in job["steps"])


def test_kubernetes_smoke_shards_match() -> None:
    count = _matrix()["smoke_shards"]
    job = _job("bazel-kind-matrix-ci.yml", "kind-smoke")
    assert job["strategy"]["matrix"]["shard"] == list(range(1, count + 1))
    assert f"{{0}}/{count}" in job["name"]


def test_warm_cache_builds_every_kubernetes_shard() -> None:
    count = _matrix()["smoke_shards"]
    script = _run_scripts(_job("bazel-kind-matrix-ci.yml", "warm-kind-cache"))
    assert re.findall(r"kind_smoke_shard_\{1\.\.(\d+)\}_test", script) == [str(count)]


def test_direct_shards_match() -> None:
    count = _matrix()["direct_shards"]
    job = _job("bazel-kind-direct-ci.yml", "kind-direct")
    assert job["strategy"]["matrix"]["shard"] == list(range(1, count + 1))
    assert f"/{count})" in job["name"]


def test_firewall_scenarios_match() -> None:
    expected = _matrix()["firewall_scenarios"]
    job = _job("bazel-kind-matrix-ci.yml", "kind-firewall-rules-smoke")
    assert sorted(job["strategy"]["matrix"]["scenario"]) == expected
