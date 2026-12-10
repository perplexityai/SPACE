#!/usr/bin/env python3
"""Generate Bazel BUILD.bazel files and crate feature annotations from Cargo manifests."""

import fnmatch
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

# Additional build.rs data inputs outside the crate directory.
EXTRA_BUILD_SCRIPT_DATA = {
    "crates/l10_foundation/common/jobs": ["//:db_inputs"],
    "crates/l20_domain/credential/injection": ["//:proto_inputs"],
    "crates/l20_domain/credential/provider/proto": ["//:proto_inputs"],
    "crates/l20_domain/execution/common": ["//:proto_inputs"],
    "crates/l20_domain/host/layout": [
        "//:Cargo.toml",
        "//:infra/space/identity/node-identities.sh",
    ],
    "crates/l20_domain/net/common": ["//:proto_inputs"],
    "crates/l20_domain/net/gateway/protocol": ["//:proto_inputs"],
    "crates/l20_domain/node/mgr/protocol": ["//:proto_inputs"],
    "crates/l20_domain/sbx/mgr/protocol": ["//:proto_inputs"],
    "crates/l20_domain/spaced/guest/protocol": ["//:proto_inputs"],
    "crates/l20_domain/spaced/protocol": ["//:proto_inputs"],
    "crates/l30_storage/build/mgr/store": ["//:db_inputs"],
    "crates/l30_storage/db/migrate": ["//:db_inputs"],
    "crates/l30_storage/node/ctl/store": ["//:db_inputs"],
    "crates/l30_storage/node/mgr/store": ["//:db_inputs"],
    "crates/l30_storage/node/runtime/manager/store": ["//:db_inputs"],
    "crates/l30_storage/sbx/mgr/migrations": ["//:db_inputs"],
    "crates/l30_storage/template/mgr/store": ["//:db_inputs"],
    "crates/l30_storage/volmgr/store": ["//:db_inputs"],
    "crates/l40_api/build/mgr/client": ["//:proto_inputs"],
    "crates/l40_api/credmgr/client": ["//:proto_inputs"],
    "crates/l40_api/node/api/client": ["//:proto_inputs"],
    "crates/l40_api/node/ctl/client": ["//:proto_inputs"],
    "crates/l40_api/node/runtime/core": ["//:proto_inputs"],
    "crates/l40_api/node/runtime/manager/client": ["//:proto_inputs"],
    "crates/l40_api/template/mgr/client": ["//:proto_inputs"],
    "crates/l40_api/volmgr/client": ["//:proto_inputs"],
    "crates/test_support/db/test/fixtures": ["//:db_inputs"],
}

# Cross-crate compile_data inputs needed by include_str!/include_bytes!,
# sqlx::migrate!, or subpackage fixtures.
EXTRA_COMPILE_DATA = {
    "crates/l10_foundation/common/jobs": ["//:db_inputs"],
    "crates/l10_foundation/migration/checksums": ["//:db_inputs"],
    "crates/l20_domain/execution/common": ["//:proto_inputs"],
    "crates/l20_domain/net/common": ["//shim:testdata"],
    "crates/l30_storage/build/mgr/store": ["//:db_inputs"],
    "crates/l30_storage/db/migrate": ["//:db_inputs"],
    "crates/l30_storage/node/ctl/store": ["//:db_inputs"],
    "crates/l30_storage/node/mgr/store": ["//:db_inputs"],
    "crates/l30_storage/node/runtime/manager/store": ["//:db_inputs"],
    "crates/l30_storage/sbx/mgr/migrations": ["//:db_inputs"],
    "crates/l30_storage/sbx/mgr/store": ["//:db_inputs"],
    "crates/l30_storage/template/mgr/store": ["//:db_inputs"],
    "crates/l30_storage/volmgr/store": ["//:db_inputs"],
    "crates/l40_api/api": ["//:firecracker_recipes"],
    "crates/l40_api/build/mgr/engine": [
        "//:proto_inputs",
        "//:templates/firecracker/seed/rootfs-builder.sh",
        "//crates/l40_api/sbx/mgr/server:sources",
    ],
    "crates/l40_api/build/mgr/server": ["//:db_inputs"],
    "crates/l40_api/internal/api/server": ["//:proto_inputs"],
    "crates/l40_api/node/ctl/kubernetes": ["//:proto_inputs"],
    "crates/l40_api/node/mgr/client": ["//:proto_inputs"],
    "crates/l40_api/node/mgr/server": ["//:nftables_inputs"],
    "crates/l40_api/node/runtime/manager/server": ["//:db_inputs"],
    "crates/l40_api/sandbox/pod": [
        "//crates/l40_api/sandbox/pod/fixtures:all_snapshots",
        "//shim:testdata",
    ],
    "crates/l40_api/sbx/mgr/server": ["//:proto_inputs"],
    "crates/test_support/db/test/fixtures": ["//:db_inputs"],
}

# Additional runtime test data inputs outside the crate directory.
EXTRA_TEST_DATA = {
    "crates/l10_foundation/sqlite": ["//:db_inputs"],
    "crates/l20_domain/spaced/update": ["//:scripts/build/agent-bundle.py"],
    "crates/l30_storage/template/release/original": ["//:scripts/bootstrap-templates.sh"],
    "crates/l40_api/build/mgr/engine": [
        "//:Cargo.toml",
        "//:firecracker_recipes",
    ],
    "crates/l40_api/cluster/controller/server": ["//:docs/configuration.md"],
}

# Additional runtime env vars for test targets.
EXTRA_TEST_ENV = {
    "crates/tools/archcheck": {
        "CARGO": "$(rootpath @rules_rust//rust/toolchain:current_cargo_files)",
    },
}

# Crates that retain env!("CARGO_MANIFEST_DIR") at runtime (for example in unit
# tests) rather than only in compile-time include_str!/include_bytes! calls.
# Setting a relative CARGO_MANIFEST_DIR avoids embedding sandbox execroot paths
# in compiled artifacts.
RELATIVE_MANIFEST_DIR_CRATES: set[str] = {
    "crates/l10_foundation/observability",
    "crates/l10_foundation/sqlite",
    "crates/l20_domain/spaced/update",
    "crates/l30_storage/sbx/mgr/store",
    "crates/l30_storage/template/release/original",
    "crates/l40_api/build/mgr/engine",
    "crates/l40_api/cluster/controller/server",
    "crates/tools/archcheck",
}

# Crates whose unit tests share process-global state or timing-sensitive deadlines
# (or saturate disk fsync under 64-thread libtest) and therefore run with --test-threads=1.
SINGLE_THREADED_UNIT_TEST_CRATES: set[str] = {
    "crates/l10_foundation/host/command",
    "crates/l10_foundation/kube/leader/election",
    "crates/l10_foundation/work/coalescer",
    "crates/l30_storage/sbx/mgr/store",
    "crates/l40_api/data/plane/server",
    "crates/l40_api/node/ctl/server",
    "crates/l40_api/sbx/mgr/server",
    "crates/l40_api/spaced/guest/file/watch",
}

# Crates whose unit tests are sensitive to concurrent CPU/disk contention from
# parallel test suites and should run exclusively.
EXCLUSIVE_UNIT_TEST_CRATES: set[str] = {
    "crates/l10_foundation/kube/leader/election",
    "crates/l30_storage/sbx/mgr/store",
    "crates/l40_api/sbx/mgr/server",
}

# Crates whose unit tests gate privileged netns/mount operations on UID 0
# (via root_or_skip). Remote execution containers often run as UID 0 without
# CAP_NET_ADMIN/CAP_SYS_ADMIN (and with setns/unshare blocked by seccomp),
# causing those tests to execute and fail with EPERM instead of skipping.
NO_REMOTE_EXEC_UNIT_TEST_CRATES: set[str] = {
    "crates/l10_foundation/netns",
    "crates/l40_api/net/gateway/client",
    "crates/l40_api/sbx/mgr/server",
}

# Crates whose unit tests require external services or host privileges unavailable
# inside Bazel's hermetic sandbox (Docker/Postgres/Redis fixtures, root/ACLs/dev,
# full-workspace source scans, or host loopback routing).
MANUAL_UNIT_TEST_CRATES: set[str] = {
    # Require Docker/Postgres/Redis test fixtures (/var/run/docker.sock).
    "crates/l10_foundation/migration/checksums",
    "crates/l10_foundation/postgres/contention",
    "crates/l10_foundation/redis/limiter",
    "crates/l30_storage/accounts/store",
    "crates/l30_storage/admin/audit/store",
    "crates/l30_storage/byok/store",
    "crates/l30_storage/cluster/pool",
    "crates/l30_storage/cluster/trigger/queue",
    "crates/l30_storage/credential/injection/store",
    "crates/l30_storage/data/plane/session/store",
    "crates/l30_storage/db/migrate",
    "crates/l30_storage/direct/coordinator",
    "crates/l30_storage/direct/store",
    "crates/l30_storage/firewall/rules/store",
    "crates/l30_storage/node/execution/inventory/store",
    "crates/l30_storage/node/group/store",
    "crates/l30_storage/node/registration/store",
    "crates/l30_storage/node/status/store",
    "crates/l30_storage/node/template/inventory/store",
    "crates/l30_storage/postgres/pool",
    "crates/l30_storage/public/operation/store",
    "crates/l30_storage/public/operation/test/fixtures",
    "crates/l30_storage/runtime/environment/catalog/store",
    "crates/l30_storage/runtime/environment/policy/store",
    "crates/l30_storage/runtime/upgrade/campaign/store",
    "crates/l30_storage/sandbox/admission/store",
    "crates/l30_storage/sandbox/portability",
    "crates/l30_storage/sandbox/quarantine/store",
    "crates/l30_storage/sandbox/store",
    "crates/l30_storage/sandbox/teardown",
    "crates/l30_storage/sandbox/test/fixtures",
    "crates/l30_storage/snapshot/store",
    "crates/l30_storage/snapshot/test/fixtures",
    "crates/l30_storage/template/release/original",
    "crates/l30_storage/template/release/store",
    "crates/l30_storage/template/store",
    "crates/l30_storage/template/test/fixtures",
    "crates/l40_api/accounts/auth",
    "crates/l40_api/api",
    "crates/l40_api/build/mgr/engine",
    "crates/l40_api/cluster/controller/server",
    "crates/l40_api/cluster/reconciler",
    "crates/l40_api/credmgr/server",
    "crates/l40_api/data/plane/sessions",
    "crates/l40_api/federated/identity/resolver",
    "crates/l40_api/internal/api/server",
    "crates/l40_api/node/mgr/server",
    "crates/l40_api/public/operation/engine",
    "crates/l40_api/sandbox/admission",
    "crates/l40_api/sandbox/lifecycle",
    "crates/l40_api/snapshot/retention",
    "crates/l40_api/substrate/core",
    "crates/l40_api/substrate/direct",
    "crates/l40_api/substrate/kubernetes",
    "crates/l40_api/substrate/placement",
    "crates/l40_api/template/builds",
    "crates/l40_api/template/mgr/server",
    "crates/test_support/db/test/fixtures",
    # Scans all workspace crate sources for OTLP metric uniqueness.
    "crates/l10_foundation/observability",
    # Relays exempt TLS host via 0.0.0.0 host loopback routing.
    "crates/l40_api/net/gateway/server",
    # Require root-owned filesystem checks, private /dev, or POSIX ACLs/groups.
    "crates/l40_api/node/runtime/core",
    "crates/l40_api/node/runtime/supervisor",
    "crates/l40_api/spaced/guest/execution",
}


def discover_workspace_crates(workspace: dict) -> dict[Path, dict]:
    manifests = {
        p.parent.resolve(): tomllib.loads(p.read_text())
        for p in (ROOT / "crates").rglob("Cargo.toml")
    }
    selected = {
        d
        for d in manifests
        if any(
            fnmatch.fnmatchcase(d.relative_to(ROOT).as_posix(), member)
            for member in workspace["members"]
        )
    }
    while True:
        discovered = set(selected)
        for directory in selected:
            manifest = manifests[directory]
            for table in [manifest, *manifest.get("target", {}).values()]:
                for kind in ("dependencies", "build-dependencies", "dev-dependencies"):
                    for name, dep in table.get(kind, {}).items():
                        base = directory
                        if isinstance(dep, dict) and dep.get("workspace"):
                            dep = workspace["dependencies"][name]
                            base = ROOT
                        if isinstance(dep, dict) and "path" in dep:
                            target = (base / dep["path"]).resolve()
                            if target in manifests:
                                discovered.add(target)
        if discovered == selected:
            break
        selected = discovered
    return {d: manifests[d] for d in sorted(selected)}


def _escape_starlark_string(value: str) -> str:
    out = []
    for ch in value:
        if ch == "\\":
            out.append("\\\\")
        elif ch == '"':
            out.append('\\"')
        elif ch == "\n":
            out.append("\\n")
        elif ch == "\r":
            out.append("\\r")
        elif ch == "\t":
            out.append("\\t")
        elif ord(ch) < 0x20:
            out.append(f"\\x{ord(ch):02x}")
        else:
            out.append(ch)
    return '"' + "".join(out) + '"'


def format_starlark_value(value, indent: int = 4) -> str:
    if isinstance(value, bool):
        return "True" if value else "False"
    if value is None:
        return "None"
    if isinstance(value, str):
        return _escape_starlark_string(value)
    if isinstance(value, list):
        if not value:
            return "[]"
        inner = ",\n".join(
            " " * (indent + 4) + format_starlark_value(v, indent + 4) for v in value
        )
        return "[\n" + inner + ",\n" + " " * indent + "]"
    if isinstance(value, dict):
        if not value:
            return "{}"
        inner = ",\n".join(
            " " * (indent + 4)
            + format_starlark_value(k, indent + 4)
            + ": "
            + format_starlark_value(v, indent + 4)
            for k, v in value.items()
        )
        return "{\n" + inner + ",\n" + " " * indent + "}"
    return repr(value)


def _collect_dev_requested_features(
    workspace: dict, crates: dict[Path, dict]
) -> dict[str, set[str]]:
    requested: dict[str, set[str]] = {}
    for manifest in crates.values():
        for table in [manifest, *manifest.get("target", {}).values()]:
            for name, dep in table.get("dev-dependencies", {}).items():
                if not isinstance(dep, dict):
                    continue
                feats = list(dep.get("features", []))
                pkg = dep.get("package", name)
                if dep.get("workspace"):
                    ws_dep = workspace["dependencies"].get(name, {})
                    if isinstance(ws_dep, dict):
                        pkg = ws_dep.get("package", pkg)
                        feats.extend(ws_dep.get("features", []))
                if feats:
                    requested.setdefault(pkg, set()).update(feats)
    return requested


def main() -> None:
    workspace = tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]
    crates = discover_workspace_crates(workspace)
    dev_requested_features = _collect_dev_requested_features(workspace, crates)
    all_crate_source_labels = [
        f"//{d.relative_to(ROOT).as_posix()}:sources" for d in crates
    ]

    annotations = []
    for directory, manifest in crates.items():
        path = directory.relative_to(ROOT).as_posix()
        package = manifest["package"]
        values = {
            k: workspace["package"][k] if v == {"workspace": True} else v
            for k, v in package.items()
        }

        all_features = set(manifest.get("features", {}))
        for table in [manifest, *manifest.get("target", {}).values()]:
            for name, dep in table.get("dependencies", {}).items():
                if (
                    isinstance(dep, dict)
                    and dep.get("optional")
                    and not any(
                        "dep:" + name in f
                        for f in manifest.get("features", {}).values()
                    )
                ):
                    all_features.add(name)

        # Keep test-only features (such as test-hooks) out of normal library and
        # binary annotations unless another workspace crate's dev-dependencies
        # require that feature on this crate's :lib target.
        crate_dev_reqs = dev_requested_features.get(values["name"], set())
        normal_features = {
            f
            for f in all_features
            if not f.startswith("test-") or f in crate_dev_reqs
        }
        # Only forward test-only features to test targets when all dependencies
        # they activate are already available on the resolved dependency graph.
        manifest_features = manifest.get("features", {})
        test_only_features = []
        for f in sorted(all_features - normal_features):
            deps_activated = manifest_features.get(f, [])
            if any(d.startswith("dep:") for d in deps_activated):
                continue
            if any(
                "/" in d
                and d.split("/", 1)[1] not in dev_requested_features.get(
                    d.split("/", 1)[0].rstrip("?"), set()
                )
                for d in deps_activated
            ):
                continue
            test_only_features.append(f)

        feat_list = ", ".join(
            format_starlark_value(f) for f in sorted(normal_features)
        )
        annotations.append(
            f'crate.annotation(\n'
            f'    crate = {format_starlark_value(values["name"])},\n'
            f'    crate_features = [{feat_list}],\n'
            f'    repositories = ["crates"],\n'
            f')\n'
        )

        lib_path = manifest.get("lib", {}).get("path", "src/lib.rs")
        library = lib_path if (directory / lib_path).is_file() else None

        binaries = {
            b["name"]: b.get("path", "src/main.rs")
            for b in manifest.get("bin", [])
        }
        if package.get("autobins", True):
            if (directory / "src/main.rs").is_file() and "src/main.rs" not in binaries.values():
                binaries.setdefault(values["name"], "src/main.rs")
            for binary in sorted((directory / "src/bin").glob("*.rs")):
                binaries.setdefault(binary.stem, binary.relative_to(directory).as_posix())
            for binary in sorted((directory / "src/bin").glob("*/main.rs")):
                binaries.setdefault(binary.parent.name, binary.relative_to(directory).as_posix())
        binaries = dict(sorted(binaries.items()))

        integrations = {
            t["name"]: {
                "harness": t.get("harness", True),
                "path": t.get("path", "tests/" + t["name"] + ".rs"),
            }
            for t in manifest.get("test", [])
        }
        if package.get("autotests", True):
            for t in sorted((directory / "tests").glob("*.rs")):
                integrations.setdefault(
                    t.stem,
                    {"harness": True, "path": t.relative_to(directory).as_posix()},
                )
        integrations = dict(sorted(integrations.items()))

        examples = {
            e["name"]: e.get("path", "examples/" + e["name"] + ".rs")
            for e in manifest.get("example", [])
        }
        if package.get("autoexamples", True):
            for e in sorted((directory / "examples").glob("*.rs")):
                examples.setdefault(e.stem, e.relative_to(directory).as_posix())
        examples = dict(sorted(examples.items()))

        env = {
            "CARGO_PKG_" + k.upper().replace("-", "_"): str(values.get(k, ""))
            for k in [
                "description",
                "homepage",
                "license",
                "license-file",
                "name",
                "repository",
                "rust-version",
                "version",
            ]
        }
        env["CARGO_PKG_AUTHORS"] = ":".join(values.get("authors", []))
        env = dict(sorted(env.items()))

        args = {
            "binaries": binaries,
            "build_script": (directory / "build.rs").is_file(),
            "env": env,
            "examples": examples,
            "integrations": integrations,
            "library": library,
            "library_name": manifest.get("lib", {}).get(
                "name", values["name"].replace("-", "_")
            ),
            "package": values["name"],
            "proc_macro": manifest.get("lib", {}).get("proc-macro", False),
            "version": values["version"],
        }
        if path in EXTRA_BUILD_SCRIPT_DATA:
            args["extra_build_script_data"] = EXTRA_BUILD_SCRIPT_DATA[path]
        if path in EXTRA_COMPILE_DATA:
            args["extra_compile_data"] = EXTRA_COMPILE_DATA[path]
        extra_test_data = list(EXTRA_TEST_DATA.get(path, []))
        if path == "crates/tools/archcheck":
            extra_test_data.extend(
                [
                    "//:ARCHITECTURE.toml",
                    "//:Cargo.toml",
                    "//:architecture-baseline.toml",
                    "//:db_inputs",
                    "@rules_rust//rust/toolchain:current_cargo_files",
                    *all_crate_source_labels,
                ]
            )
        if extra_test_data:
            args["extra_test_data"] = extra_test_data
        if path in EXTRA_TEST_ENV:
            args["extra_test_env"] = EXTRA_TEST_ENV[path]
        if test_only_features:
            args["test_crate_features"] = test_only_features
        if path in RELATIVE_MANIFEST_DIR_CRATES:
            args["relative_manifest_dir"] = True
        if path in MANUAL_UNIT_TEST_CRATES:
            args["manual_unit_tests"] = True
        if path in SINGLE_THREADED_UNIT_TEST_CRATES:
            args["unit_test_args"] = ["--test-threads=1"]
        unit_test_tags = []
        if path in EXCLUSIVE_UNIT_TEST_CRATES:
            unit_test_tags.append("exclusive")
        if path in NO_REMOTE_EXEC_UNIT_TEST_CRATES:
            unit_test_tags.append("no-remote-exec")
        if unit_test_tags:
            args["unit_test_tags"] = unit_test_tags

        lines = [
            '# Generated by bazel/generate_rust_targets.py. Do not edit by hand.',
            'load("//bazel:rust.bzl", "space_rust_crate")',
            "",
            "space_rust_crate(",
        ]
        for key in sorted(args):
            lines.append(f"    {key} = {format_starlark_value(args[key], 4)},")
        lines.append(")")
        lines.append("")
        (directory / "BUILD.bazel").write_text("\n".join(lines))

    module_header = (
        '"""Generated Cargo workspace crate feature annotations.\n\n'
        'Regenerate with: python3 bazel/generate_rust_targets.py\n'
        '"""\n\n'
        'crate = use_extension("@rules_rs//rs:extensions.bzl", "crate")\n\n'
    )
    (ROOT / "bazel/crates.MODULE.bazel").write_text(module_header + "\n".join(annotations))
    print(f"Generated BUILD.bazel for {len(crates)} workspace crates.")


if __name__ == "__main__":
    main()
