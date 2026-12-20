"""Check configured Rust graphs, including negative controls on the resolved data."""

import argparse
import json
from pathlib import Path


def release_policy(text):
    banned = set()
    prefix = None
    for line in text.splitlines():
        scope, value = line.split()
        if scope == "all":
            banned.add(value)
        elif scope == "workspace-prefix" and prefix is None:
            prefix = value
        else:
            raise ValueError(f"invalid release policy: {line}")
    if not banned or not prefix:
        raise ValueError("incomplete release feature policy")
    return banned, prefix


def violations(row, graph, policy):
    crate = row["crate"]
    if crate in graph.get("forbidden_crates", []):
        yield f"{row['label']} includes forbidden crate {crate}"
    for dep in row["deps"]:
        if dep in graph["forbidden_deps"].get(crate, []):
            yield f"{row['label']} directly depends on forbidden {dep}"
        if dep in graph["allowed"] and crate not in graph["allowed"][dep]:
            yield f"{row['label']} directly depends on {dep}"
    for field in ("deps", "features"):
        for item in graph["required_" + field].get(crate, []):
            if item not in row[field]:
                yield f"{row['label']} missing {field}: {item}"
    for feature in row["features"]:
        forbidden = feature in graph["forbidden"].get(crate, [])
        if policy:
            banned, prefix = policy
            forbidden |= feature in banned or (
                row["workspace"] and feature.startswith(prefix)
            )
        if forbidden:
            yield f"{row['label']} enables {feature}"


def check(graph, policy=None):
    rows = [json.loads(row) for row in graph["rows"]]
    required = set(graph["required"])
    for key in ("required_deps", "required_features", "forbidden_deps"):
        required.update(graph[key])
    missing = required - {row["crate"] for row in rows}
    if missing:
        raise ValueError(f"incomplete configured graph: missing {sorted(missing)}")
    errors = [error for row in rows for error in violations(row, graph, policy)]
    if errors:
        raise ValueError("\n".join(errors))

    # Mutate one actual row at a time so unrelated failures cannot satisfy a
    # negative control. Every denied direct edge and feature must be caught.
    def expect(row, expected):
        actual = list(violations(row, graph, policy))
        if actual != expected:
            raise AssertionError(f"expected {expected}, got {actual}")

    by_name = {row["crate"]: row for row in rows}
    for crate, deps in graph["forbidden_deps"].items():
        row = by_name[crate]
        for dep in deps:
            expect(
                dict(row, deps=[*row["deps"], dep]),
                [f"{row['label']} directly depends on forbidden {dep}"],
            )
    for field in ("deps", "features"):
        for crate, items in graph["required_" + field].items():
            row = by_name[crate]
            for item in items:
                changed = dict(row)
                changed[field] = [value for value in row[field] if value != item]
                expect(changed, [f"{row['label']} missing {field}: {item}"])
    for crate in graph.get("forbidden_crates", []):
        expect(
            {"crate": crate, "label": "fixture", "deps": [], "features": []},
            [f"fixture includes forbidden crate {crate}"],
        )
    for dep in graph["allowed"]:
        row = next(row for row in rows if dep in row["deps"])
        expect(
            dict(row, crate="unexpected_caller", label="fixture", deps=[dep]),
            [f"fixture directly depends on {dep}"],
        )
    for crate, features in graph["forbidden"].items():
        row = by_name[crate]
        for feature in features:
            expect(
                dict(row, features=[*row["features"], feature]),
                [f"{row['label']} enables {feature}"],
            )
    if policy:
        for workspace, feature, rejected in [
            (True, "test-capture", True),
            (True, "test-other", True),
            (False, "test-hooks", True),
            (False, "test-support", True),
            (False, "test-util", False),
        ]:
            row = next(row for row in rows if row["workspace"] == workspace)
            expect(
                dict(row, features=[feature]),
                [f"{row['label']} enables {feature}"] if rejected else [],
            )


def main():
    from python.runfiles import runfiles

    parser = argparse.ArgumentParser()
    parser.add_argument("graphs", nargs="+")
    parser.add_argument("--policy")
    args = parser.parse_args()
    files = runfiles.Create()

    def read(name):
        path = files.Rlocation(name) if files is not None else None
        if not path:
            raise FileNotFoundError(f"cannot resolve Bazel runfile: {name}")
        return Path(path).read_text(encoding="utf-8")

    policy = release_policy(read(args.policy)) if args.policy else None
    for name in args.graphs:
        check(json.loads(read(name)), policy)


if __name__ == "__main__":
    main()
