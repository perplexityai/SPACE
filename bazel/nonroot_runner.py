"""Run the complement of the nextest privileged group using the same libtest binary."""

import argparse
import os
import pwd
import re
import subprocess
import sys
import tomllib
from pathlib import Path


def privileged_patterns(
    expression: str, package: str, binary: str
) -> list[re.Pattern[str]] | None:
    """Parse the checked-in clause forms; fail closed on unsupported nextest syntax."""
    patterns = []
    for clause in expression.strip().splitlines():
        clause = clause.strip().removeprefix("or ")
        if match := re.fullmatch(r"binary_id\(([-\w:]+)\)", clause):
            if match[1] == binary:
                return None
            continue
        match = re.fullmatch(r"\(package\(([-\w]+)\) and test\(([^()]+)\)\)", clause)
        if not match:
            raise ValueError(f"unsupported privileged clause: {clause}")
        if match[1] != package:
            continue
        selector = match[2]
        if selector.startswith("="):
            pattern = "^" + re.escape(selector[1:]) + "$"
        elif selector.startswith("/") and selector.endswith("/"):
            pattern = selector[1:-1]
        elif re.fullmatch(r"[\w:]+", selector):
            pattern = re.escape(selector)
        else:
            raise ValueError(f"unsupported test selector: {selector}")
        patterns.append(re.compile(pattern))
    return patterns


def check_inventory(package, patterns, tests, filters=None):
    """Validate package selectors on the whole unit binary, not a filtered run."""
    for pattern in patterns:
        if not any(pattern.search(test) for test in tests):
            raise ValueError(
                f".config/nextest.toml: privileged selector {pattern.pattern!r} "
                f"matches no compiled unit test in {package}"
            )
    if filters:
        expected = {t for t in tests if any(p.search(t) for p in patterns)}
        actual = {t for t in tests if any(f in t for f in filters)}
        if actual != expected:
            raise ValueError(
                f"{package}: privileged Bazel filters differ from nextest: "
                f"missing {sorted(expected - actual)}, extra {sorted(actual - expected)}"
            )


def list_tests(exe, args):
    inventory = subprocess.check_output(
        [exe, "--list", "--format=terse", *args], text=True
    )
    return [
        line.removesuffix(": test")
        for line in inventory.splitlines()
        if line.endswith(": test")
    ]


def prepare_node_fixture() -> None:
    # trusted_paths requires a root-owned installation root even when the
    # sandbox beneath it is absent. Never create it on a developer's host.
    if os.geteuid() == 0:
        if not Path.cwd().is_relative_to("/buildbuddy-execroot"):
            raise SystemExit("node fixture setup requires the disposable RBE sandbox")
        user = pwd.getpwnam("buildbuddy")
        Path("/space").mkdir(mode=0o755, exist_ok=True)
        os.setgroups([])
        os.setgid(user.pw_gid)
        os.setuid(user.pw_uid)
        os.environ["HOME"] = user.pw_dir
    # Node-manager checks artifact ancestry. Use the sandbox's sticky /tmp
    # instead of its group-writable execroot.
    os.environ["TMPDIR"] = "/tmp"


def main() -> None:
    from python.runfiles import runfiles

    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--nextest", required=True)
    parser.add_argument("--target", required=True)
    parser.add_argument("--node-fixture", action="store_true")
    parser.add_argument("--tool", action="append", default=[])
    parser.add_argument("--check-filter", action="append")
    # The inventory always needs terse output, regardless of the format
    # requested for the actual test run.
    parser.add_argument("--format")
    args, forwarded = parser.parse_known_args()
    if args.node_fixture:
        prepare_node_fixture()
    if not args.check_filter:
        if os.geteuid() == 0:
            raise SystemExit("the unprivileged Rust partition requires a non-root user")
        if os.environ.get("SPACE_CI_REQUIRE_TEST_PRIVILEGE") != "unprivileged":
            raise SystemExit("missing unprivileged Rust partition policy")
    files = runfiles.Create()

    def resolve(label: str) -> Path:
        return Path(files.Rlocation(label))

    package = tomllib.loads(resolve(args.manifest).read_text())["package"]["name"]
    binary = package
    if args.target.startswith("integration_"):
        binary += "::" + args.target.removeprefix("integration_")
    overrides = tomllib.loads(resolve(args.nextest).read_text())["profile"]["default"][
        "overrides"
    ]
    (expression,) = [
        rule["filter"] for rule in overrides if rule.get("test-group") == "privileged"
    ]
    patterns = privileged_patterns(expression, package, binary)
    if patterns is None:
        print(f"{binary} is entirely privileged")
        return
    if args.tool:
        os.environ["PATH"] = os.pathsep.join(
            [*(str(resolve(t).parent) for t in args.tool), os.environ["PATH"]]
        )
    exe = str(resolve(args.binary))
    tests = list_tests(exe, forwarded)
    # The privileged CI inventory includes Linux-only cases. Do not require
    # those names on other development platforms.
    if args.check_filter or (args.target == "unit_test" and sys.platform == "linux"):
        # Companions normally pass only these execution options. A developer's
        # positional filter or --skip must not make a live selector look stale.
        full = tests
        if any(
            a != "--include-ignored" and not a.startswith("--test-threads=")
            for a in forwarded
        ):
            full = list_tests(exe, ["--include-ignored"])
        check_inventory(package, patterns, full, args.check_filter)
        if args.check_filter:
            privileged = set(list_tests(exe, ["--include-ignored", *args.check_filter]))
            ordinary = set(list_tests(exe, [f"--skip={f}" for f in args.check_filter]))
            if not privileged or ordinary != set(full) - privileged:
                raise SystemExit(f"{package}: invalid libtest partition")
            print(f"{package}: {len(ordinary)} ordinary, {len(privileged)} privileged")
            return
    if not tests:
        raise SystemExit(f"no libtest inventory for {binary}")
    selected = [
        test for test in tests if not any(pattern.search(test) for pattern in patterns)
    ]
    print(
        f"{binary}: running {len(selected)} of {len(tests)} tests as uid {os.geteuid()}",
        flush=True,
    )
    if selected:
        if args.format is not None:
            forwarded.append(f"--format={args.format}")
        if "--exact" not in forwarded:
            forwarded.append("--exact")
        # A caller can pass multiple positional filters. Do not let an
        # explicitly named privileged case re-enter the exact selection.
        for test in (set(tests) - set(selected)).intersection(forwarded):
            forwarded.append(f"--skip={test}")
        os.execv(exe, [exe, *forwarded, *selected])


if __name__ == "__main__":
    main()
