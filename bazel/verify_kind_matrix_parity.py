#!/usr/bin/env python3
"""Verify Bazel Kind Matrix CI matches Legacy Main CI's scenario selection.

Parses `.github/workflows/main-ci.yml`, `.github/workflows/kind-ci.yml`,
`.github/workflows/bazel-kind-matrix-ci.yml`, and `bazel/systemtest/BUILD.bazel`,
then runs `space_smoke`'s actual registry selection and shard partitioning
(`joint_inventories` + `select_shard`) to assert identical tiers, shard counts,
selected scenario sets, and per-shard assignments.
"""

from __future__ import annotations

import argparse
import ast
import json
from dataclasses import dataclass
from pathlib import Path
import re
import shlex
import sys

import yaml

try:
    from python.runfiles import Runfiles
except ImportError:  # pragma: no cover - standalone invocation outside Bazel
    Runfiles = None

from space_smoke.scenarios import REGISTRY
from space_smoke.sharding import JOINT_SURFACES, joint_inventories, select_shard


@dataclass(frozen=True)
class LaneConfig:
    name: str
    tiers: tuple[str, ...]
    shard_count: int
    browser_selection: str
    substrate: str
    include_scenarios: tuple[str, ...] = ()


def resolve_runfile(rlocation_path: str) -> Path:
    path = Path(rlocation_path)
    if path.is_file():
        return path
    runfiles = Runfiles.Create() if Runfiles is not None else None
    if runfiles is None:
        raise FileNotFoundError(
            f"failed to initialize Bazel runfiles while resolving '{rlocation_path}'"
        )
    resolved = runfiles.Rlocation(rlocation_path)
    if not resolved:
        raise FileNotFoundError(
            f"failed to resolve Bazel runfile '{rlocation_path}'"
        )
    resolved_path = Path(resolved)
    if not resolved_path.is_file():
        raise FileNotFoundError(
            f"resolved Bazel runfile '{rlocation_path}' does not exist at '{resolved_path}'"
        )
    return resolved_path


def _load_yaml(path: Path) -> dict:
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{path}: expected top-level YAML mapping")
    return data


def _parse_tiers(raw: str) -> tuple[str, ...]:
    tiers = tuple(part.strip() for part in raw.split(",") if part.strip())
    if not tiers:
        raise ValueError(f"empty tier list: {raw!r}")
    return tiers


def _validate_contiguous_shards(shards: list[int], source: str) -> int:
    if not shards or shards != list(range(1, len(shards) + 1)):
        raise ValueError(f"{source}: expected contiguous shards 1..N, got {shards!r}")
    return len(shards)


def parse_legacy_main_lane(main_ci_path: Path, kind_ci_path: Path) -> LaneConfig:
    main_ci = _load_yaml(main_ci_path)
    kind_ci = _load_yaml(kind_ci_path)

    # PyYAML parses unquoted `on:` as boolean True in YAML 1.1.
    kind_on = kind_ci.get("on") if "on" in kind_ci else kind_ci.get(True, {})
    inputs = kind_on.get("workflow_call", {}).get("inputs", {})

    main_kind_with = main_ci.get("jobs", {}).get("kind_smoke", {}).get("with", {}) or {}

    raw_tiers = main_kind_with.get(
        "smoke_tiers", inputs.get("smoke_tiers", {}).get("default", "routine")
    )
    console_scenarios = bool(
        main_kind_with.get(
            "console_scenarios",
            inputs.get("console_scenarios", {}).get("default", False),
        )
    )
    placement_scenarios = bool(
        main_kind_with.get(
            "placement_scenarios",
            inputs.get("placement_scenarios", {}).get("default", False),
        )
    )
    substrate = str(
        main_kind_with.get(
            "substrate", inputs.get("substrate", {}).get("default", "kubernetes")
        )
    )

    # Locate the Kubernetes sharded smoke job in kind-ci.yml.
    smoke_job = None
    for job in kind_ci.get("jobs", {}).values():
        if not isinstance(job, dict):
            continue
        matrix = job.get("strategy", {}).get("matrix", {})
        if isinstance(matrix, dict) and "shard" in matrix:
            smoke_job = job
            break
    if smoke_job is None:
        raise ValueError(f"{kind_ci_path}: no sharded smoke job with strategy.matrix.shard")

    raw_shard_expr = smoke_job["strategy"]["matrix"]["shard"]
    if isinstance(raw_shard_expr, list):
        shards = [int(x) for x in raw_shard_expr]
    else:
        match = re.search(r"(\[[0-9,\s]+\])", str(raw_shard_expr))
        if not match:
            raise ValueError(
                f"{kind_ci_path}: could not parse shard list from {raw_shard_expr!r}"
            )
        shards = [int(x) for x in json.loads(match.group(1))]
    shard_count = _validate_contiguous_shards(shards, str(kind_ci_path))

    include_scenarios: tuple[str, ...] = ()
    if placement_scenarios:
        job_env = smoke_job.get("env", {}) or {}
        inc_expr = str(job_env.get("SPACE_SMOKE_INCLUDE_SCENARIOS", ""))
        match = re.search(r"'([^']+)'", inc_expr)
        if not match:
            raise ValueError(
                f"{kind_ci_path}: placement_scenarios=true but could not parse "
                f"SPACE_SMOKE_INCLUDE_SCENARIOS from {inc_expr!r}"
            )
        include_scenarios = tuple(
            part.strip() for part in match.group(1).split(",") if part.strip()
        )

    return LaneConfig(
        name="legacy main-ci.yml -> kind-ci.yml",
        tiers=_parse_tiers(str(raw_tiers)),
        shard_count=shard_count,
        browser_selection="run" if console_scenarios else "withhold",
        substrate=substrate,
        include_scenarios=include_scenarios,
    )


def _parse_systemtest_build_bazel(build_path: Path) -> tuple[int, dict[str, str]]:
    tree = ast.parse(build_path.read_text(encoding="utf-8"), filename=str(build_path))
    shard_count: int | None = None
    base_env: dict[str, str] | None = None

    for node in tree.body:
        if not isinstance(node, ast.Assign) or len(node.targets) != 1:
            continue
        target = node.targets[0]
        if not isinstance(target, ast.Name):
            continue
        if target.id == "_KIND_SMOKE_SHARD_COUNT":
            val = ast.literal_eval(node.value)
            if not isinstance(val, int):
                raise ValueError(f"{build_path}: _KIND_SMOKE_SHARD_COUNT must be int")
            shard_count = val
        elif target.id == "_KIND_KUBERNETES_SMOKE_BASE_ENV":
            val = ast.literal_eval(node.value)
            if not isinstance(val, dict):
                raise ValueError(
                    f"{build_path}: _KIND_KUBERNETES_SMOKE_BASE_ENV must be dict"
                )
            base_env = {str(k): str(v) for k, v in val.items()}

    if shard_count is None:
        raise ValueError(f"{build_path}: missing _KIND_SMOKE_SHARD_COUNT")
    if base_env is None:
        raise ValueError(f"{build_path}: missing _KIND_KUBERNETES_SMOKE_BASE_ENV")
    return shard_count, base_env


def _extract_test_env_flags(run_script: str) -> dict[str, str]:
    """Extract `--test_env=KEY=VALUE` flags from a workflow step's shell script."""
    collapsed = run_script.replace("\\\n", " ")
    test_env: dict[str, str] = {}
    tokens = shlex.split(collapsed, comments=True)
    idx = 0
    while idx < len(tokens):
        tok = tokens[idx]
        if tok.startswith("--test_env="):
            pair = tok[len("--test_env=") :]
            if "=" in pair:
                k, v = pair.split("=", 1)
                test_env[k] = v
        elif tok == "--test_env" and idx + 1 < len(tokens):
            pair = tokens[idx + 1]
            if "=" in pair:
                k, v = pair.split("=", 1)
                test_env[k] = v
            idx += 1
        idx += 1
    return test_env


def parse_bazel_matrix_lane(
    bazel_ci_path: Path, systemtest_build_path: Path
) -> tuple[LaneConfig, int]:
    bazel_ci = _load_yaml(bazel_ci_path)
    kind_smoke = bazel_ci.get("jobs", {}).get("kind-smoke")
    if not isinstance(kind_smoke, dict):
        raise ValueError(f"{bazel_ci_path}: missing jobs.kind-smoke")

    raw_shards = kind_smoke.get("strategy", {}).get("matrix", {}).get("shard")
    if not isinstance(raw_shards, list):
        raise ValueError(f"{bazel_ci_path}: missing jobs.kind-smoke.strategy.matrix.shard")
    workflow_shard_count = _validate_contiguous_shards(
        [int(x) for x in raw_shards], str(bazel_ci_path)
    )

    bazel_test_step = None
    for step in kind_smoke.get("steps", []):
        if isinstance(step, dict) and "kind_smoke_shard_" in str(step.get("run", "")):
            bazel_test_step = step
            break
    if bazel_test_step is None:
        raise ValueError(
            f"{bazel_ci_path}: no step invoking kind_smoke_shard_* in kind-smoke"
        )

    test_env = _extract_test_env_flags(str(bazel_test_step.get("run", "")))
    build_shard_count, base_env = _parse_systemtest_build_bazel(systemtest_build_path)

    # In Bazel, target `env` overrides `--test_env`. If `_KIND_KUBERNETES_SMOKE_BASE_ENV`
    # hardcodes SPACE_SMOKE_TIERS, that is the effective value at runtime.
    effective_tiers = (
        base_env.get("SPACE_SMOKE_TIERS")
        or test_env.get("SPACE_SMOKE_TIERS")
        or "routine"
    )
    browser_selection = (
        base_env.get("SPACE_SMOKE_BROWSER_SCENARIOS")
        or test_env.get("SPACE_SMOKE_BROWSER_SCENARIOS")
        or "run"
    )
    substrate = (
        base_env.get("SPACE_KIND_SUBSTRATE")
        or test_env.get("SPACE_KIND_SUBSTRATE")
        or "kubernetes"
    )

    return (
        LaneConfig(
            name="bazel bazel-kind-matrix-ci.yml + bazel/systemtest/BUILD.bazel",
            tiers=_parse_tiers(effective_tiers),
            shard_count=workflow_shard_count,
            browser_selection=browser_selection,
            substrate=substrate,
        ),
        build_shard_count,
    )


def compute_shard_plan(
    lane: LaneConfig,
) -> dict[int, tuple[tuple[str, str], ...]]:
    inventories = joint_inventories(
        REGISTRY,
        template=None,
        tiers=lane.tiers,
        include_scenarios=lane.include_scenarios,
        backend="kind",
        browser_selection=lane.browser_selection,
        substrate=lane.substrate,
    )
    plan: dict[int, tuple[tuple[str, str], ...]] = {}
    for shard_index in range(1, lane.shard_count + 1):
        entries: list[tuple[str, str]] = []
        for surface in JOINT_SURFACES:
            chosen = select_shard(
                inventories[surface],
                index=shard_index,
                count=lane.shard_count,
                api_surface=surface,
                inventories=inventories,
            )
            entries.extend((surface, scenario.id) for scenario in chosen)
        plan[shard_index] = tuple(entries)
    return plan


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--main-ci-yml", required=True)
    parser.add_argument("--kind-ci-yml", required=True)
    parser.add_argument("--bazel-kind-matrix-ci-yml", required=True)
    parser.add_argument("--systemtest-build-bazel", required=True)
    args = parser.parse_args(argv)

    legacy = parse_legacy_main_lane(
        resolve_runfile(args.main_ci_yml),
        resolve_runfile(args.kind_ci_yml),
    )
    bazel, build_shard_count = parse_bazel_matrix_lane(
        resolve_runfile(args.bazel_kind_matrix_ci_yml),
        resolve_runfile(args.systemtest_build_bazel),
    )

    errors: list[str] = []

    if bazel.shard_count != build_shard_count:
        errors.append(
            f"Bazel shard count mismatch: bazel-kind-matrix-ci.yml has "
            f"{bazel.shard_count} shards vs _KIND_SMOKE_SHARD_COUNT={build_shard_count} "
            f"in bazel/systemtest/BUILD.bazel"
        )
    if legacy.shard_count != bazel.shard_count:
        errors.append(
            f"Shard count mismatch: legacy={legacy.shard_count} vs bazel={bazel.shard_count}"
        )
    if legacy.tiers != bazel.tiers:
        errors.append(
            f"Smoke tiers mismatch: legacy={legacy.tiers} vs bazel={bazel.tiers}"
        )
    if legacy.browser_selection != bazel.browser_selection:
        errors.append(
            f"Browser scenario mode mismatch: legacy={legacy.browser_selection!r} "
            f"vs bazel={bazel.browser_selection!r}"
        )
    if legacy.substrate != bazel.substrate:
        errors.append(
            f"Substrate mismatch: legacy={legacy.substrate!r} vs bazel={bazel.substrate!r}"
        )

    legacy_plan = compute_shard_plan(legacy)
    bazel_plan = compute_shard_plan(bazel)

    legacy_pairs = {pair for pairs in legacy_plan.values() for pair in pairs}
    bazel_pairs = {pair for pairs in bazel_plan.values() for pair in pairs}

    missing_in_bazel = sorted(legacy_pairs - bazel_pairs)
    extra_in_bazel = sorted(bazel_pairs - legacy_pairs)
    if missing_in_bazel:
        errors.append(
            f"Missing {len(missing_in_bazel)} scenario(s) in Bazel Kind Matrix CI: "
            + ", ".join(f"{surface}:{sid}" for surface, sid in missing_in_bazel)
        )
    if extra_in_bazel:
        errors.append(
            f"Extra {len(extra_in_bazel)} scenario(s) in Bazel Kind Matrix CI: "
            + ", ".join(f"{surface}:{sid}" for surface, sid in extra_in_bazel)
        )

    if legacy.shard_count == bazel.shard_count:
        for shard_index in range(1, legacy.shard_count + 1):
            if legacy_plan[shard_index] != bazel_plan[shard_index]:
                l_set = set(legacy_plan[shard_index])
                b_set = set(bazel_plan[shard_index])
                only_l = sorted(l_set - b_set)
                only_b = sorted(b_set - l_set)
                errors.append(
                    f"Shard {shard_index}/{legacy.shard_count} assignment drift: "
                    f"legacy-only={[f'{s}:{i}' for s, i in only_l]}, "
                    f"bazel-only={[f'{s}:{i}' for s, i in only_b]}"
                )

    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1

    unique_scenarios = {sid for _, sid in legacy_pairs}
    print(
        f"OK: Bazel Kind Matrix CI matches Legacy Main CI "
        f"(tiers={','.join(legacy.tiers)}, shards={legacy.shard_count}, "
        f"{len(unique_scenarios)} unique scenarios / {len(legacy_pairs)} executions)."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
