#!/usr/bin/env python3
"""Verify `.github/workflows/artifact-ci.yml` stays in sync with `bazel/main_ci_artifacts.bzl`.

`docker/BUILD.bazel` (`//docker:bundle_images` and `//docker:*_test`) and
`bazel/BUILD.bazel` (`//bazel:main_ci_artifacts` and `//bazel:main_ci_artifact_tests`)
all derive their target lists directly from `MAIN_CI_BUNDLE_IMAGES` in Starlark.
This test only parses `.github/workflows/artifact-ci.yml` (which Starlark cannot
read at load time) to ensure every matrix feature is accounted for.
"""

from __future__ import annotations

import argparse
from pathlib import Path
import sys

import yaml
from python.runfiles import Runfiles


def resolve_runfile(rlocation_path: str) -> Path:
    runfiles = Runfiles.Create()
    if runfiles is None:
        raise FileNotFoundError(
            f"failed to initialize Bazel runfiles while resolving '{rlocation_path}'"
        )
    resolved = runfiles.Rlocation(rlocation_path)
    if not resolved:
        raise FileNotFoundError(
            f"failed to resolve Bazel runfile '{rlocation_path}'"
        )
    path = Path(resolved)
    if not path.is_file():
        raise FileNotFoundError(
            f"resolved Bazel runfile '{rlocation_path}' does not exist at '{path}'"
        )
    return path


def parse_artifact_ci_features(artifact_ci: Path) -> set[str]:
    data = yaml.safe_load(artifact_ci.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{artifact_ci}: expected top-level YAML mapping")
    include = (
        data.get("jobs", {})
        .get("bundle_images", {})
        .get("strategy", {})
        .get("matrix", {})
        .get("include")
    )
    if not isinstance(include, list) or not include:
        raise ValueError(
            f"{artifact_ci}: missing jobs.bundle_images.strategy.matrix.include list"
        )
    features: set[str] = set()
    for idx, entry in enumerate(include):
        if (
            not isinstance(entry, dict)
            or not isinstance(entry.get("feature"), str)
            or not entry["feature"].strip()
        ):
            raise ValueError(
                f"{artifact_ci}: matrix include entry {idx} missing non-empty string 'feature'"
            )
        features.add(entry["feature"].strip())
    return features


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact-ci-yml", required=True)
    parser.add_argument("--bazel-feature", action="append", default=[])
    parser.add_argument("--non-bazel-feature", action="append", default=[])
    args = parser.parse_args()

    artifact_ci_path = resolve_runfile(args.artifact_ci_yml)
    yaml_features = parse_artifact_ci_features(artifact_ci_path)
    bazel_features = set(args.bazel_feature)
    non_bazel_features = set(args.non_bazel_feature)

    errors: list[str] = []

    overlap = sorted(bazel_features & non_bazel_features)
    if overlap:
        errors.append(
            f"features listed as both Bazel and non-Bazel: {', '.join(overlap)}"
        )

    declared = bazel_features | non_bazel_features
    for feat in sorted(yaml_features - declared):
        errors.append(
            f"artifact-ci.yml feature '{feat}' is missing from bazel/main_ci_artifacts.bzl"
        )
    for feat in sorted(declared - yaml_features):
        errors.append(
            f"bazel/main_ci_artifacts.bzl feature '{feat}' is not present in artifact-ci.yml"
        )

    if errors:
        print("ERROR: Main CI artifact parity failures:", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print(
        f"Verified Main CI artifact parity: {len(bazel_features)} Bazel OCI images "
        f"and {len(non_bazel_features)} non-Bazel feature(s) match artifact-ci.yml."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
