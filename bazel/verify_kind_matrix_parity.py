#!/usr/bin/env python3
"""Verify Bazel Kind Matrix CI matches Legacy Main CI's scenario selection.

Parses `.github/workflows/main-ci.yml`, `.github/workflows/kind-ci.yml`,
`.github/workflows/bazel-kind-matrix-ci.yml`, and `bazel/systemtest/BUILD.bazel`,
then invokes `space_smoke.sharding.{joint_inventories,select_shard}` (the same
entry points used by `space_smoke/__main__.py` and `kind_parallel_report.py`)
to assert identical tiers, shard counts, and per-shard scenario assignments.
"""

from __future__ import annotations

import argparse
import ast
import json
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


def _resolve(path_or_rlocation: str) -> Path:
    path = Path(path_or_rlocation)
    if path.is_file():
        return path
    runfiles = Runfiles.Create() if Runfiles is not None else None
    resolved = runfiles.Rlocation(path_or_rlocation) if runfiles else None
    if not resolved or not Path(resolved).is_file():
        raise FileNotFoundError(f"cannot resolve runfile '{path_or_rlocation}'")
    return Path(resolved)


def _tiers(raw: str) -> tuple[str, ...]:
    tiers = tuple(part.strip() for part in raw.split(",") if part.strip())
    if not tiers:
        raise ValueError(f"empty tier list: {raw!r}")
    return tiers


def _shard_count(shards: list[int], source: str) -> int:
    if not shards or shards != list(range(1, len(shards) + 1)):
        raise ValueError(f"{source}: expected contiguous shards 1..N, got {shards!r}")
    return len(shards)


def parse_legacy_lane(main_ci_path: Path, kind_ci_path: Path) -> dict:
    main_ci = yaml.safe_load(main_ci_path.read_text(encoding="utf-8"))
    kind_ci = yaml.safe_load(kind_ci_path.read_text(encoding="utf-8"))
    kind_on = kind_ci.get("on") if "on" in kind_ci else kind_ci.get(True, {})
    inputs = kind_on.get("workflow_call", {}).get("inputs", {})
    with_cfg = main_ci.get("jobs", {}).get("kind_smoke", {}).get("with", {}) or {}

    raw_tiers = with_cfg.get(
        "smoke_tiers", inputs.get("smoke_tiers", {}).get("default", "routine")
    )
    console = bool(
        with_cfg.get(
            "console_scenarios",
            inputs.get("console_scenarios", {}).get("default", False),
        )
    )
    substrate = str(
        with_cfg.get("substrate", inputs.get("substrate", {}).get("default", "kubernetes"))
    )

    smoke_job = next(
        (
            job
            for job in kind_ci.get("jobs", {}).values()
            if isinstance(job, dict)
            and isinstance(job.get("strategy", {}).get("matrix"), dict)
            and "shard" in job["strategy"]["matrix"]
        ),
        None,
    )
    if smoke_job is None:
        raise ValueError(f"{kind_ci_path}: no sharded smoke job found")

    raw_shards = smoke_job["strategy"]["matrix"]["shard"]
    if isinstance(raw_shards, list):
        shards = [int(x) for x in raw_shards]
    else:
        match = re.search(r"(\[[0-9,\s]+\])", str(raw_shards))
        if not match:
            raise ValueError(f"{kind_ci_path}: cannot parse shard list from {raw_shards!r}")
        shards = [int(x) for x in json.loads(match.group(1))]

    return {
        "tiers": _tiers(str(raw_tiers)),
        "shard_count": _shard_count(shards, str(kind_ci_path)),
        "browser_selection": "run" if console else "withhold",
        "substrate": substrate,
    }


def _parse_systemtest_build(build_path: Path) -> tuple[int, dict[str, str]]:
    tree = ast.parse(build_path.read_text(encoding="utf-8"), filename=str(build_path))
    values = {
        node.targets[0].id: ast.literal_eval(node.value)
        for node in tree.body
        if isinstance(node, ast.Assign)
        and len(node.targets) == 1
        and isinstance(node.targets[0], ast.Name)
        and node.targets[0].id in {"_KIND_SMOKE_SHARD_COUNT", "_KIND_KUBERNETES_SMOKE_BASE_ENV"}
    }
    return int(values["_KIND_SMOKE_SHARD_COUNT"]), {
        str(k): str(v) for k, v in values["_KIND_KUBERNETES_SMOKE_BASE_ENV"].items()
    }


def _extract_test_env(run_script: str) -> dict[str, str]:
    tokens = shlex.split(run_script.replace("\\\n", " "), comments=True)
    env: dict[str, str] = {}
    for idx, tok in enumerate(tokens):
        pair = (
            tok[len("--test_env=") :]
            if tok.startswith("--test_env=")
            else tokens[idx + 1]
            if tok == "--test_env" and idx + 1 < len(tokens)
            else ""
        )
        if "=" in pair:
            k, v = pair.split("=", 1)
            env[k] = v
    return env


def parse_bazel_lane(bazel_ci_path: Path, build_path: Path) -> tuple[dict, int]:
    bazel_ci = yaml.safe_load(bazel_ci_path.read_text(encoding="utf-8"))
    job = bazel_ci["jobs"]["kind-smoke"]
    workflow_shards = _shard_count(
        [int(x) for x in job["strategy"]["matrix"]["shard"]], str(bazel_ci_path)
    )
    step = next(
        (
            s
            for s in job.get("steps", [])
            if isinstance(s, dict) and "kind_smoke_shard_" in str(s.get("run", ""))
        ),
        None,
    )
    if step is None:
        raise ValueError(f"{bazel_ci_path}: no step invoking kind_smoke_shard_*")

    test_env = _extract_test_env(str(step.get("run", "")))
    build_shards, base_env = _parse_systemtest_build(build_path)

    # In Bazel, target `env` overrides `--test_env`.
    effective_tiers = (
        base_env.get("SPACE_SMOKE_TIERS")
        or test_env.get("SPACE_SMOKE_TIERS")
        or "routine"
    )
    return (
        {
            "tiers": _tiers(effective_tiers),
            "shard_count": workflow_shards,
            "browser_selection": base_env.get("SPACE_SMOKE_BROWSER_SCENARIOS")
            or test_env.get("SPACE_SMOKE_BROWSER_SCENARIOS")
            or "run",
            "substrate": base_env.get("SPACE_KIND_SUBSTRATE")
            or test_env.get("SPACE_KIND_SUBSTRATE")
            or "kubernetes",
        },
        build_shards,
    )


def compute_shard_plan(
    lane: dict, *, exclude_drain_v1: bool = False
) -> dict[int, tuple[tuple[str, str], ...]]:
    inventories = joint_inventories(
        REGISTRY,
        template=None,
        tiers=lane["tiers"],
        include_scenarios=(),
        backend="kind",
        browser_selection=lane["browser_selection"],
        substrate=lane["substrate"],
    )
    return {
        shard: tuple(
            (surface, scenario.id)
            for surface in JOINT_SURFACES
            for scenario in select_shard(
                inventories[surface],
                index=shard,
                count=lane["shard_count"],
                api_surface=surface,
                inventories=inventories,
            )
            if not (exclude_drain_v1 and scenario.drain_v1)
        )
        for shard in range(1, lane["shard_count"] + 1)
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--main-ci-yml", required=True)
    parser.add_argument("--kind-ci-yml", required=True)
    parser.add_argument("--bazel-kind-matrix-ci-yml", required=True)
    parser.add_argument("--systemtest-build-bazel", required=True)
    args = parser.parse_args(argv)

    legacy = parse_legacy_lane(_resolve(args.main_ci_yml), _resolve(args.kind_ci_yml))
    bazel, build_shards = parse_bazel_lane(
        _resolve(args.bazel_kind_matrix_ci_yml), _resolve(args.systemtest_build_bazel)
    )

    errors: list[str] = []
    if bazel["shard_count"] != build_shards:
        errors.append(
            f"Bazel shard count mismatch: workflow={bazel['shard_count']} vs "
            f"_KIND_SMOKE_SHARD_COUNT={build_shards}"
        )
    if legacy["shard_count"] != bazel["shard_count"]:
        errors.append(
            f"Shard count mismatch: legacy={legacy['shard_count']} vs bazel={bazel['shard_count']}"
        )
    if legacy["tiers"] != bazel["tiers"]:
        errors.append(
            f"Smoke tiers mismatch: legacy={legacy['tiers']} vs bazel={bazel['tiers']}"
        )

    legacy_plan = compute_shard_plan(legacy)
    bazel_plan = compute_shard_plan(bazel)

    legacy_pairs = {pair for pairs in legacy_plan.values() for pair in pairs}
    bazel_pairs = {pair for pairs in bazel_plan.values() for pair in pairs}
    if missing := sorted(legacy_pairs - bazel_pairs):
        errors.append(
            f"Missing {len(missing)} scenario(s) in Bazel Kind Matrix CI: "
            + ", ".join(f"{surface}:{sid}" for surface, sid in missing)
        )
    if extra := sorted(bazel_pairs - legacy_pairs):
        errors.append(
            f"Extra {len(extra)} scenario(s) in Bazel Kind Matrix CI: "
            + ", ".join(f"{surface}:{sid}" for surface, sid in extra)
        )

    if legacy["shard_count"] == bazel["shard_count"]:
        for shard in range(1, legacy["shard_count"] + 1):
            if legacy_plan[shard] != bazel_plan[shard]:
                l_set, b_set = set(legacy_plan[shard]), set(bazel_plan[shard])
                errors.append(
                    f"Shard {shard}/{legacy['shard_count']} assignment drift: "
                    f"legacy-only={[f'{s}:{i}' for s, i in sorted(l_set - b_set)]}, "
                    f"bazel-only={[f'{s}:{i}' for s, i in sorted(b_set - l_set)]}"
                )

    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1

    # On drain-v2 Kind benches (both legacy and Bazel), space_smoke skips
    # `scenario.drain_v1` scenarios after partitioning (`_apply_drain_v1`).
    executed_plan = compute_shard_plan(legacy, exclude_drain_v1=True)
    executed_pairs = [pair for pairs in executed_plan.values() for pair in pairs]
    executed_unique = {sid for _, sid in executed_pairs}
    drain_v1_skipped = len(legacy_pairs) - len(executed_pairs)
    print(
        f"OK: Bazel Kind Matrix CI matches Legacy Main CI "
        f"(tiers={','.join(legacy['tiers'])}, shards={legacy['shard_count']}, "
        f"{len(executed_unique)} unique / {len(executed_pairs)} executed"
        f"{f', +{drain_v1_skipped} drain_v1 skipped on drain-v2 benches' if drain_v1_skipped else ''})."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
