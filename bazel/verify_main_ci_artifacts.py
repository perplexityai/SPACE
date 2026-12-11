#!/usr/bin/env python3
"""Verify Bazel Main CI artifact targets cover `.github/workflows/artifact-ci.yml`.

Checks that:
1. Every non-UI feature in `artifact-ci.yml`'s `bundle_images` matrix maps to a
   Bazel OCI image in `//docker:bundle_images` and a `container_structure_test`
   in `//bazel:main_ci_artifact_tests`.
2. `shim_artifact` (`containerd-shim-space-v2` + SHA-256 + `shim_elf_test`) is
   covered by `//bazel:main_ci_artifacts` and `//bazel:main_ci_artifact_tests`.
"""

from __future__ import annotations

import argparse
import ast
from pathlib import Path
import sys

import yaml

# Mapping from `artifact-ci.yml` bundle_images matrix feature name to the
# corresponding Bazel OCI target name in `docker/BUILD.bazel`.
FEATURE_TO_OCI_IMAGE = {
    "api": "api_image",
    "builder": "builder_bundle_image",
    "cluster-controller": "cluster_controller_image",
    "data-plane": "data_plane_image",
    "rollout-mng": "rollout_mng_image",
    "worker": "worker_image",
}

# Features intentionally outside non-UI Bazel OCI coverage (Node/Vite UI bundle).
NON_BAZEL_FEATURES = {"ui"}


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


def parse_rule_string_list_attr(
    build_file: Path, rule_name: str, attr_name: str
) -> list[str]:
    tree = ast.parse(build_file.read_text(encoding="utf-8"), filename=str(build_file))
    for node in tree.body:
        if not (isinstance(node, ast.Expr) and isinstance(node.value, ast.Call)):
            continue
        call = node.value
        name_val = None
        attr_val = None
        for kw in call.keywords:
            if kw.arg == "name" and isinstance(kw.value, ast.Constant):
                name_val = kw.value.value
            elif kw.arg == attr_name:
                attr_val = kw.value
        if name_val == rule_name:
            if not isinstance(attr_val, ast.List):
                raise ValueError(
                    f"{build_file}: target '{rule_name}' attribute '{attr_name}' is not a list literal"
                )
            return [
                elt.value
                for elt in attr_val.elts
                if isinstance(elt, ast.Constant) and isinstance(elt.value, str)
            ]
    raise ValueError(f"{build_file}: missing target '{rule_name}'")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact-ci-yml", required=True)
    parser.add_argument("--docker-build", required=True)
    parser.add_argument("--bazel-build", required=True)
    args = parser.parse_args()

    artifact_ci = Path(args.artifact_ci_yml)
    docker_build = Path(args.docker_build)
    bazel_build = Path(args.bazel_build)

    features = parse_artifact_ci_features(artifact_ci)
    bundle_srcs = set(parse_rule_string_list_attr(docker_build, "bundle_images", "srcs"))
    main_artifacts = set(parse_rule_string_list_attr(bazel_build, "main_ci_artifacts", "srcs"))
    main_tests = set(parse_rule_string_list_attr(bazel_build, "main_ci_artifact_tests", "tests"))

    errors: list[str] = []

    unknown_features = sorted(features - set(FEATURE_TO_OCI_IMAGE) - NON_BAZEL_FEATURES)
    for feat in unknown_features:
        errors.append(
            f"artifact-ci.yml feature '{feat}' is not mapped in FEATURE_TO_OCI_IMAGE"
        )

    for feat in sorted(features - NON_BAZEL_FEATURES):
        img = FEATURE_TO_OCI_IMAGE[feat]
        if f":{img}" not in bundle_srcs:
            errors.append(f"//docker:bundle_images is missing :{img} (for feature '{feat}')")
        if f"//docker:{img}_test" not in main_tests:
            errors.append(
                f"//bazel:main_ci_artifact_tests is missing //docker:{img}_test (for feature '{feat}')"
            )

    for required in (
        "//docker:bundle_images",
        "//shim:containerd-shim-space-v2",
        "//shim:containerd-shim-space-v2_sha256",
    ):
        if required not in main_artifacts:
            errors.append(f"//bazel:main_ci_artifacts is missing {required}")

    if "//shim:shim_elf_test" not in main_tests:
        errors.append("//bazel:main_ci_artifact_tests is missing //shim:shim_elf_test")

    if errors:
        print("ERROR: Main CI artifact parity failures:", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print(
        f"Verified Main CI artifact parity: {len(features - NON_BAZEL_FEATURES)} OCI images "
        f"+ containerd-shim-space-v2 covered by //bazel:main_ci_artifacts and "
        f"//bazel:main_ci_artifact_tests."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
