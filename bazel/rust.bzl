"""SPACE Rust compilation macros with per-target error policy checks."""

load("@crates//:defs.bzl", _lint_config = "lint_config")
load("@rules_rs//rs:cargo_build_script.bzl", _cargo_build_script = "cargo_build_script")
load("@rules_rs//rs:rust_binary.bzl", _rust_binary = "rust_binary")
load("@rules_rs//rs:rust_library.bzl", _rust_library = "rust_library")
load("@rules_rs//rs:rust_proc_macro.bzl", _rust_proc_macro = "rust_proc_macro")
load("@rules_rs//rs:rust_test.bzl", _rust_test = "rust_test")
load("@rules_rust//rust:defs.bzl", _rust_doc_test = "rust_doc_test")
load(
    "@space_dev_test_rules//:defs.bzl",
    _DEV_TEST_RULES_ENABLED = "ENABLED",
    _service_test = "service_test",
    _sh_test = "sh_test",
)
load("@with_cfg.bzl", "with_cfg")

_REPO_ROOT = Label("//:Cargo.toml").workspace_root

# Matches [workspace.package].version in Cargo.toml and version in MODULE.bazel
# so targets without an explicit version attribute still receive CARGO_PKG_VERSION.
_WORKSPACE_VERSION = "0.8.2"

_LIBRARY_ROOTS = (
    "crates/l10_foundation/",
    "crates/l20_domain/",
    "crates/l30_storage/",
    "crates/l40_api/",
)

_ALL_ROOTS = _LIBRARY_ROOTS + (
    "crates/l50_app/",
    "crates/test_support/",
    "crates/tools/",
)

def _starts_with_any(path, prefixes):
    for prefix in prefixes:
        if path.startswith(prefix):
            return True
    return False

def _is_production_rust_file(file):
    if not file.is_source or not file.short_path.endswith(".rs"):
        return False
    path = file.short_path
    if not _starts_with_any(path, _ALL_ROOTS):
        return False
    if file.basename == "build.rs" or file.basename.endswith("tests.rs"):
        return False
    if "/tests/" in path or "/benches/" in path or "/examples/" in path:
        return False
    return True

def _rlocationpath(ctx, file):
    if file.short_path.startswith("../"):
        return file.short_path[3:]
    return "{}/{}".format(ctx.workspace_name, file.short_path)

def _rust_error_policy_test_impl(ctx):
    prod_srcs = [f for f in ctx.files.srcs if _is_production_rust_file(f)]
    lib_srcs = [f for f in prod_srcs if _starts_with_any(f.short_path, _LIBRARY_ROOTS)]

    runner = ctx.executable._runner
    exe = ctx.actions.declare_file(ctx.label.name)
    ctx.actions.symlink(
        output = exe,
        target_file = runner,
        is_executable = True,
    )

    runfiles = ctx.runfiles(files = prod_srcs)
    runfiles = runfiles.merge(ctx.attr._runner[DefaultInfo].default_runfiles)
    return [
        DefaultInfo(
            executable = exe,
            runfiles = runfiles,
        ),
        testing.TestEnvironment({
            "RUST_ERROR_POLICY_ALL_SRCS": "\n".join([_rlocationpath(ctx, f) for f in prod_srcs]),
            "RUST_ERROR_POLICY_LIB_SRCS": "\n".join([_rlocationpath(ctx, f) for f in lib_srcs]),
        }),
    ]

rust_error_policy_test = rule(
    implementation = _rust_error_policy_test_impl,
    test = True,
    attrs = {
        "srcs": attr.label_list(
            allow_files = [".rs"],
            doc = "Rust source files checked against SPACE's error policy.",
        ),
        "_runner": attr.label(
            default = Label("//bazel:rust_error_policy_test_runner"),
            executable = True,
            cfg = "target",
        ),
    },
)

def _register_crate_sources():
    if native.package_name().startswith("crates/") and not native.existing_rule("crate_sources"):
        native.filegroup(
            name = "crate_sources",
            srcs = ["Cargo.toml"] + native.glob(
                [
                    "**/*.rs",
                    "**/*.sql",
                ],
                allow_empty = True,
            ),
            visibility = ["//:__pkg__"],
        )

def _emit_error_policy_test(name, visibility, srcs):
    rust_error_policy_test(
        name = name + "_error_policy_test",
        srcs = srcs,
        size = "small",
        tags = ["rust-error-policy"],
        visibility = visibility,
    )

def _prefix_manifest_dir(env):
    if not _REPO_ROOT or type(env) != "dict":
        return env
    manifest_dir = env.get("CARGO_MANIFEST_DIR")
    if not manifest_dir or manifest_dir.startswith("/") or manifest_dir.startswith(_REPO_ROOT + "/"):
        return env
    updated = dict(env)
    updated["CARGO_MANIFEST_DIR"] = _REPO_ROOT + "/" + manifest_dir
    return updated

def _with_manifest_dir(kwargs, attr_name):
    if attr_name in kwargs:
        kwargs = dict(kwargs)
        kwargs[attr_name] = _prefix_manifest_dir(kwargs[attr_name])
    return kwargs

def _library_impl(name, visibility, srcs, **kwargs):
    _emit_error_policy_test(name, visibility, srcs)
    _rust_library(
        name = name,
        visibility = visibility,
        srcs = srcs,
        **_with_manifest_dir(kwargs, "rustc_env")
    )

def _binary_impl(name, visibility, srcs, **kwargs):
    _emit_error_policy_test(name, visibility, srcs)
    _rust_binary(
        name = name,
        visibility = visibility,
        srcs = srcs,
        **_with_manifest_dir(kwargs, "rustc_env")
    )

def _test_impl(name, visibility, **kwargs):
    _rust_test(
        name = name,
        visibility = visibility,
        **_with_manifest_dir(kwargs, "rustc_env")
    )

_space_rust_library = macro(
    inherit_attrs = _rust_library,
    attrs = {
        "rustc_env": attr.string_dict(configurable = False),
        "srcs": attr.label_list(allow_files = [".rs"], mandatory = True),
        "version": attr.string(default = _WORKSPACE_VERSION),
    },
    implementation = _library_impl,
)

_space_rust_binary = macro(
    inherit_attrs = _rust_binary,
    attrs = {
        "rustc_env": attr.string_dict(configurable = False),
        "srcs": attr.label_list(allow_files = [".rs"], mandatory = True),
        # No SPACE Rust binary embeds Bazel workspace status; disable stamping
        # so volatile-status.txt (BUILD_TIMESTAMP) does not bust remote caches
        # under --config=release / --config=kind-direct.
        "stamp": attr.int(default = 0),
        "version": attr.string(default = _WORKSPACE_VERSION),
    },
    implementation = _binary_impl,
)

_space_rust_test = macro(
    inherit_attrs = _rust_test,
    attrs = {
        "rustc_env": attr.string_dict(configurable = False),
        "stamp": attr.int(default = 0),
        "version": attr.string(default = _WORKSPACE_VERSION),
    },
    implementation = _test_impl,
)

def _with_lint_config(kwargs):
    if "lint_config" in kwargs:
        return kwargs
    lint_config = _lint_config()
    if lint_config == None:
        return kwargs

    # MODULE.bazel aliases crate.from_cargo(name = "space_crates") as @crates
    # via use_repo(crate, crates = "space_crates"), whereas @crates//:defs.bzl
    # emits string labels prefixed with the raw hub name @space_crates//.
    if lint_config.startswith("@space_crates//"):
        lint_config = "@crates//" + lint_config.removeprefix("@space_crates//")
    updated = dict(kwargs)
    updated["lint_config"] = lint_config
    return updated

# Mirror the independent no-default-feature runs in rust-side-checks.sh.
# Keep the SDK and Tokio dev-dependencies even in the featureless test.
_OBSERVABILITY_NO_METRICS = (
    "@crates//:datadog-",
    "@crates//:http-",
    # Distinguish opentelemetry itself from the opentelemetry-proto dev-dep.
    "@crates//:opentelemetry-0.",
    "@crates//:opentelemetry-otlp-",
    "@crates//:tonic-",
    "@crates//:tracing-opentelemetry-",
)
_OBSERVABILITY_METRICS_VARIANTS = (
    ("feature_otlp_metrics", ["otlp-metrics"], ("@crates//:datadog-", "@crates//:tracing-opentelemetry-")),
    ("feature_otel", ["opentelemetry-otlp", "otel", "otlp-metrics"], ("@crates//:datadog-",)),
    ("feature_datadog", ["datadog", "opentelemetry-otlp", "otel", "otlp-metrics"], ()),
)

# Isolated-feature library and unit-test variants matching the
# `--no-default-features` Clippy checks in `ci/scripts/run-rust-checks.sh`.
# Emitting these variants in `bazel/rust.bzl` avoids duplicating
# Gazelle-managed targets in `crates/*/BUILD.bazel`, keeps every variant
# non-manual so `bazel build --config=ci --config=clippy //crates/...` and
# `bazel test --config=ci //...` cover them automatically, and enforces
# feature isolation by omitting optional deps belonging to excluded features.
_ISOLATED_FEATURE_VARIANTS = {
    ("crates/l10_foundation/feature/flags", "lib"): (
        (
            "default_features",
            ["default", "openfeature"],
            ("//crates/l10_foundation/env/vars:lib", "@crates//:open-feature-flagd-"),
        ),
        (
            "no_default_features",
            [],
            (
                "//crates/l10_foundation/env/vars:lib",
                "@crates//:open-feature-",
                "@crates//:thiserror-",
                "@crates//:tokio-",
            ),
        ),
    ),
    ("crates/l10_foundation/feature/flags", "unit_test"): (
        (
            "no_default_features",
            [],
            (
                "//crates/l10_foundation/env/vars:lib",
                "@crates//:open-feature-",
                "@crates//:thiserror-",
            ),
        ),
    ),
    ("crates/l10_foundation/observability", "lib"): (
        ("no_default_features", [], _OBSERVABILITY_NO_METRICS + ("@crates//:opentelemetry_sdk-", "@crates//:tokio-")),
    ) + _OBSERVABILITY_METRICS_VARIANTS,
    ("crates/l10_foundation/observability", "unit_test"): (
        ("no_default_features", [], _OBSERVABILITY_NO_METRICS),
    ) + _OBSERVABILITY_METRICS_VARIANTS,
    # The entire integration crate is gated on otlp-metrics.
    ("crates/l10_foundation/observability", "integration_otlp_process_lifecycle"): _OBSERVABILITY_METRICS_VARIANTS,
    ("crates/l10_foundation/job/id", "lib"): (
        ("feature_serde", ["serde"], ("//crates/l10_foundation/sql/codec:lib",)),
        ("feature_sqlx", ["pplx-space-sql-codec", "sqlx"], ("@crates//:serde-",)),
        ("feature_rusqlite", ["pplx-space-sql-codec", "rusqlite"], ("@crates//:serde-",)),
    ),
    ("crates/l10_foundation/job/id", "unit_test"): (
        ("feature_serde", ["serde"], ()),
        ("feature_sqlx", ["pplx-space-sql-codec", "sqlx"], ("@crates//:serde-",)),
        ("feature_rusqlite", ["pplx-space-sql-codec", "rusqlite"], ("@crates//:serde-",)),
    ),
    ("crates/l20_domain/accounts", "lib"): (
        ("feature_serde", ["serde"], ("//crates/l10_foundation/sql/codec:lib",)),
        ("feature_sqlx", ["pplx-space-sql-codec", "sqlx"], ("@crates//:serde-",)),
    ),
    ("crates/l20_domain/accounts", "unit_test"): (
        ("feature_serde", ["serde"], ("//crates/l10_foundation/sql/codec:lib",)),
        ("feature_sqlx", ["pplx-space-sql-codec", "sqlx"], ("@crates//:serde-",)),
    ),
}

def _with_isolated_feature_variant(kwargs, features, excluded_dep_prefixes):
    updated = dict(kwargs)
    updated["crate_features"] = list(features)
    deps = kwargs.get("deps")
    if type(deps) == "list" and excluded_dep_prefixes:
        updated["deps"] = [
            dep
            for dep in deps
            if not _starts_with_any(dep, excluded_dep_prefixes)
        ]
    aliases = kwargs.get("aliases")
    if type(aliases) == "dict" and excluded_dep_prefixes:
        updated["aliases"] = {
            k: v
            for k, v in aliases.items()
            if not _starts_with_any(k, excluded_dep_prefixes)
        }
    return updated

# Workspace library/binary targets that check `#[cfg(feature = "test-hooks")]`
# directly. Keeping this select() wiring in `bazel/rust.bzl` avoids `# keep`
# comments in Gazelle-managed `crates/*/BUILD.bazel` files while ensuring
# default/release builds never enable `test-hooks` and `--config=kind-test-hooks`
# enables the full Kind test-hook surface.
# `//bazel:kind_test_hooks_wiring_test` fails when a crate checks the feature
# without an entry here, or keeps an entry after it stops checking.
_KIND_TEST_HOOKS_EXTRA_FEATURES = {
    ("crates/l40_api/credmgr/server", "lib"): ["test-hooks"],
    ("crates/l40_api/node/ctl/server", "lib"): ["test-hooks"],
    ("crates/l40_api/sbx/mgr/server", "lib"): ["test-hooks"],
    ("crates/l50_app/node/ctl/svc", "space-nodectl-svc"): ["test-hooks"],
}

_KIND_TEST_HOOKS_EXTRA_DEPS = {
    ("crates/l40_api/node/ctl/server", "lib"): ["@crates//:libc"],
}

def _with_release_features(kwargs, hooks_library, context_crate_features):
    # Gazelle's per-package feature lists include features requested by dev
    # dependencies. Keep those for tests, but not in deployable artifacts.
    # Do this before adding the independent Kind select below.
    features = kwargs.get("crate_features", [])
    if features == None:
        return kwargs
    if type(features) != "list":
        fail("release filtering requires a plain crate_features list")
    if hooks_library:
        features = [f for f in features if f != "test-hooks"]
    production = [f for f in features if not f.startswith("test-")]
    if context_crate_features:
        choices = dict(context_crate_features)
        if production != features:
            choices["//bazel/core:workspace_test_features"] = features
        choices["//conditions:default"] = production
        features = select(choices)
    elif production != features:
        features = select({
            "//bazel/core:release_features_enabled": production,
            "//conditions:default": features,
        })
    return dict(kwargs, crate_features = features)

def _with_kind_test_hooks(name, kwargs, context_crate_features = None):
    key = (native.package_name(), name)
    hooks_library = key == ("crates/l10_foundation/test/hooks", "lib")
    kwargs = _with_release_features(kwargs, hooks_library, context_crate_features)
    extra_features = ["test-hooks"] if hooks_library else _KIND_TEST_HOOKS_EXTRA_FEATURES.get(key)
    extra_deps = _KIND_TEST_HOOKS_EXTRA_DEPS.get(key)
    if not extra_features and not extra_deps:
        return kwargs
    updated = dict(kwargs)
    if extra_features:
        updated["crate_features"] = (kwargs.get("crate_features") or []) + select({
            "//bazel/core:kind_test_hooks_enabled": extra_features,
            "//conditions:default": [],
        })
    if extra_deps:
        updated["deps"] = (kwargs.get("deps") or []) + select({
            "//bazel/core:kind_test_hooks_enabled": extra_deps,
            "//conditions:default": [],
        })
    return updated

# Workspace libraries whose `:lib` target transitively uses
# `//crates/l10_foundation/test/hooks:lib` (via `rpc/auth`) and is linked into
# downstream `space_rust_test` targets. For each package here,
# `space_rust_library(name = "lib", ...)` emits a sibling `:lib_test_hooks`
# target wired to `//crates/l10_foundation/test/hooks:lib_test_hooks`, and
# `space_rust_test` rewrites plain-list `deps`/`aliases` to `:lib_test_hooks`.
# This keeps default and release `:lib`/binary builds free of `test-hooks`
# without duplicating targets or `# keep` comments in Gazelle-managed BUILD
# files.
_TEST_HOOKS_LIBRARY_PACKAGES = (
    "crates/l30_storage/sbx/mgr/store",
    "crates/l40_api/api",
    "crates/l40_api/build/mgr/engine",
    "crates/l40_api/control/plane",
    "crates/l40_api/credmgr/server",
    "crates/l40_api/data/plane/sessions",
    "crates/l40_api/internal/api/server",
    "crates/l40_api/public/operation/engine",
    "crates/l40_api/rpc/auth",
)

_TEST_HOOKS_DEP_REWRITES = {
    "//crates/l10_foundation/test/hooks:lib": "//crates/l10_foundation/test/hooks:lib_test_hooks",
    "//crates/l30_storage/sbx/mgr/store:lib": "//crates/l30_storage/sbx/mgr/store:lib_test_hooks",
    "//crates/l40_api/api:lib": "//crates/l40_api/api:lib_test_hooks",
    "//crates/l40_api/build/mgr/engine:lib": "//crates/l40_api/build/mgr/engine:lib_test_hooks",
    "//crates/l40_api/control/plane:lib": "//crates/l40_api/control/plane:lib_test_hooks",
    "//crates/l40_api/credmgr/server:lib": "//crates/l40_api/credmgr/server:lib_test_hooks",
    "//crates/l40_api/data/plane/sessions:lib": "//crates/l40_api/data/plane/sessions:lib_test_hooks",
    "//crates/l40_api/internal/api/server:lib": "//crates/l40_api/internal/api/server:lib_test_hooks",
    "//crates/l40_api/public/operation/engine:lib": "//crates/l40_api/public/operation/engine:lib_test_hooks",
    "//crates/l40_api/rpc/auth:lib": "//crates/l40_api/rpc/auth:lib_test_hooks",
}

def _with_test_hooks_deps(kwargs, strict = False):
    deps = kwargs.get("deps")
    if deps == None:
        return kwargs
    if type(deps) != "list":
        # Starlark select() values are opaque in legacy macros and cannot be
        # element-wise rewritten. Fail loudly when generating a `:lib_test_hooks`
        # variant (where skipping would silently drop test-hooks), while letting
        # `space_rust_test` targets with OS-conditional deps (e.g. jemallocator)
        # pass through unchanged.
        if strict:
            fail("_with_test_hooks_deps requires a plain list for deps (select() is not supported); got {}".format(type(deps)))
        return kwargs
    changed = False
    new_deps = []
    for dep in deps:
        mapped = _TEST_HOOKS_DEP_REWRITES.get(dep, dep)
        if mapped != dep:
            changed = True
        new_deps.append(mapped)
    if not changed:
        return kwargs
    updated = dict(kwargs)
    updated["deps"] = new_deps
    aliases = kwargs.get("aliases")
    if type(aliases) == "dict":
        updated["aliases"] = {
            _TEST_HOOKS_DEP_REWRITES.get(k, k): v
            for k, v in aliases.items()
        }
    return updated

def _without_test_support_feature(kwargs):
    features = kwargs.get("crate_features")
    if type(features) != "list" or "test-support" not in features:
        return kwargs
    updated = dict(kwargs)
    updated["crate_features"] = [f for f in features if f != "test-support"]
    return updated

_TEST_SUPPORT_STRIPPED_PACKAGES = (
    "crates/l30_storage/sbx/mgr/store",
    "crates/l40_api/api",
    "crates/l40_api/control/plane",
)

# Wall-time budget for Rust test targets, replacing the per-test-case budget in
# `ci/test-duration-budget.toml` with Bazel's own test timeout. Bazel's default
# for a test that sets neither `size` nor `timeout` is 300 s; a Rust test here
# gets `short` (60 s) unless it is listed below, so a test that slows down by an
# order of magnitude fails instead of going unnoticed. `test:ci` also passes
# `--test_verbose_timeout_warnings`, which reports a listed target whose
# timeout is far above its measured run time.
#
# List a target only when its measured run time on RBE is 10 s or more, and
# prefer splitting or sharding it over raising the budget again.
_DEFAULT_TEST_TIMEOUT = "short"

_TEST_TIMEOUTS = {
    ("crates/l10_foundation/btrfs", "unit_test"): "moderate",
    ("crates/l30_storage/db/migrate", "unit_test"): "moderate",
    ("crates/l30_storage/sandbox/store", "unit_test"): "moderate",
    ("crates/l30_storage/sbx/mgr/store", "unit_test"): "moderate",
    ("crates/l40_api/cluster/controller/server", "unit_test"): "moderate",
    ("crates/l40_api/control/plane", "unit_test"): "moderate",
    ("crates/l40_api/credmgr/server", "unit_test"): "moderate",
    ("crates/l40_api/data/plane/server", "unit_test"): "moderate",
    ("crates/l40_api/internal/api/server", "unit_test"): "moderate",
    ("crates/l40_api/node/mgr/server", "unit_test"): "moderate",
    ("crates/l40_api/sbx/mgr/server", "unit_test"): "moderate",
    ("crates/l40_api/spaced/guest/execution", "unit_test"): "moderate",
    ("crates/l40_api/substrate/kubernetes", "unit_test"): "moderate",
    ("crates/l40_api/template/mgr/server", "unit_test"): "moderate",
    # Five process handoffs, each waiting on real instances of the service.
    ("crates/l50_app/node/ctl/svc", "integration_handoff"): "moderate",
}

# Files a Rust test reads at run time, keyed by (package, target). This table
# and the next are here rather than as `# keep` lines in the Gazelle-managed
# BUILD files.
_TEST_DATA = {
    # otlp_names_stay_unique_across_the_catalog reads every crate's metric
    # names from the sources under crates/.
    ("crates/l10_foundation/observability", "unit_test"): ["//:workspace_crate_sources"],
}

# Tests whose cases depend on process-wide state and so cannot share libtest's
# threads, keyed by (package, target). Legacy CI runs every case in a process
# of its own.
_SERIAL_CASE_TESTS = {
    # Two sqlx_otel cases pin `off,[grpc.server]=warn` keeping an INFO span.
    # EnvFilter keeps it only while every live tracing dispatcher in the
    # process answers "always" for that callsite; a subscriber another case
    # holds at the same moment turns the cached answer into "sometimes", and
    # `EnvFilter::enabled` then refuses the span. One case at a time, no two
    # subscribers overlap.
    #
    # This also relies on case order: the test_capture cases leave two inert
    # dispatchers alive for the rest of the process, which has the same
    # effect, and libtest runs them after sqlx_otel because it sorts by name.
    ("crates/l10_foundation/observability", "unit_test"): True,
}

# Tests with a case that has failed in CI for a reason the change under test
# did not cause, keyed by (package, target). `flaky = True` reruns a failed
# shard, and Bazel reports a rerun that passes as FLAKY rather than PASSED, so
# the failure stays visible. `test:ci` already gives every test one rerun, as
# the legacy Rust tests job does with `--retries 1`; this table is the record
# of which targets are known to need it, and it gives them their reruns in a
# local `bazel test` too.
#
# Say what fails, and remove the entry once the cause is fixed and the target
# has stopped reporting FLAKY.
_FLAKY_TESTS = {
    # lock_timeout_retries_until_the_blocker_releases released its blocker
    # before the migration's first lock wait timed out.
    ("crates/l30_storage/db/migrate", "unit_test"): True,
    # A scratch-output case failed to execute a script it had just written;
    # the cause was not confirmed.
    ("crates/l40_api/build/mgr/engine", "unit_test"): True,
    # Runtime-upgrade cases read a sandbox row while the cleanup that reverts
    # it was still running, and a wait_ready case ran out a 2 s wait while the
    # shard's Postgres stalled.
    ("crates/l40_api/substrate/kubernetes", "unit_test"): True,
}

def _with_flaky(name, kwargs):
    if kwargs.get("flaky") != None or not _FLAKY_TESTS.get((native.package_name(), name)):
        return kwargs
    updated = dict(kwargs)
    updated["flaky"] = True
    return updated

def _with_test_timeout(name, kwargs):
    if kwargs.get("timeout") or kwargs.get("size"):
        return kwargs
    updated = dict(kwargs)
    updated["timeout"] = _TEST_TIMEOUTS.get((native.package_name(), name), _DEFAULT_TEST_TIMEOUT)
    return updated

def _with_test_data(name, kwargs):
    key = (native.package_name(), name)
    extra = _TEST_DATA.get(key)
    serial = _SERIAL_CASE_TESTS.get(key)
    if not extra and not serial:
        return kwargs
    updated = dict(kwargs)
    if extra:
        updated["data"] = list(kwargs.get("data") or []) + extra
    if serial:
        updated["args"] = list(kwargs.get("args") or []) + ["--test-threads=1"]
    return updated

# Packages whose `unit_test` deps hold a `select()`, which a macro cannot
# filter, and name a build script or a `:lib_test_hooks` variant. Their
# documentation examples get the crates listed here beside the library; neither
# package has an example yet.
_DOC_TEST_DEPS = {
    "crates/l40_api/node/runtime/core": [],
    "crates/l40_api/spaced/guest/server": [],
}

# Cargo dev-dependencies only a documentation example uses, so no `unit_test`
# names them.
_DOC_TEST_EXTRA_DEPS = {
    "crates/l10_foundation/uuid/id": [
        "//crates/l10_foundation/sql/codec:lib",
        "@crates//:rusqlite-0.41.1",
        "@crates//:serde-1.0.229",
    ],
    "crates/l20_domain/accounts": ["@crates//:uuid-1.26.1"],
    "crates/l20_domain/artifact/model": ["@crates//:uuid-1.26.1"],
}

def _doc_test_deps(deps):
    # A library and its `:lib_test_hooks` variant are one crate name; the
    # library under test already brings the plain one. A build script is not a
    # crate, and the library carries what its own script emits.
    override = _DOC_TEST_DEPS.get(native.package_name())
    if override != None:
        return override
    if type(deps) != "list":
        return deps
    extra = _DOC_TEST_EXTRA_DEPS.get(native.package_name(), [])
    kept = [dep for dep in deps if not dep.endswith((":lib_test_hooks", ":build_script"))]
    return kept + [dep for dep in extra if dep not in kept]

def _space_rust_doc_tests(unit_test_kwargs, doc_test_flags, variant_doc_test_visibility):
    """Runs the package's documentation examples, as `cargo test --doc` does.

    Declared with `unit_test`, which every library has and which follows it in
    the BUILD file: its deps are the library's plus Cargo's dev-dependencies,
    the crates a documentation example may use. rustdoc reads the sources
    again, so it gets the features its library was compiled with.

    Args:
      unit_test_kwargs: The attributes of the package's `unit_test`.
      doc_test_flags: Extra rustdoc flags for the main doctest.
      variant_doc_test_visibility: Visibility overrides keyed by variant suffix.
    """
    lib = native.existing_rule("lib")
    if not lib:
        return
    _rust_doc_test(
        name = "doc_test",
        timeout = _DEFAULT_TEST_TIMEOUT,
        crate = ":lib",
        crate_features = lib.get("crate_features"),
        rustdoc_flags = doc_test_flags,
        proc_macro_deps = unit_test_kwargs.get("proc_macro_deps") or [],
        deps = _doc_test_deps(unit_test_kwargs.get("deps") or []),
    )
    for suffix, features, excluded_dep_prefixes in _ISOLATED_FEATURE_VARIANTS.get((native.package_name(), "lib"), ()):
        variant = _with_isolated_feature_variant(unit_test_kwargs, features, excluded_dep_prefixes)
        _rust_doc_test(
            name = "lib_" + suffix + "_doc_test",
            visibility = variant_doc_test_visibility.get(suffix, ["//visibility:private"]),
            timeout = _DEFAULT_TEST_TIMEOUT,
            crate = ":lib_" + suffix,
            crate_features = list(features),
            proc_macro_deps = variant.get("proc_macro_deps") or [],
            deps = _doc_test_deps(variant.get("deps") or []),
        )

def space_rust_library(name, context_crate_features = None, context_excluded_dep_prefixes = None, optional_variant = None, **kwargs):
    """Declares a Rust library target with workspace lint, isolated-feature, and Kind test-hook variants.

    Args:
      name: Name of the library target.
      context_crate_features: Config settings to replacement feature lists for the main library.
      context_excluded_dep_prefixes: Config settings to optional dependency
        prefixes to omit on the main library only. Keep Gazelle's full list
        available to the isolated feature and test variants.
      optional_variant: Suffix, extra features, dependency labels and visibility for an
        opt-in sibling. Gazelle keeps the full dependency and alias lists.
      **kwargs: Additional attributes forwarded to `rust_library`.
    """
    _register_crate_sources()
    linted = _with_lint_config(kwargs)
    lib_kwargs = _without_test_support_feature(linted) if (name == "lib" and native.package_name() in _TEST_SUPPORT_STRIPPED_PACKAGES) else linted
    if optional_variant:
        suffix, extra_features, extra_deps, visibility = optional_variant
        features = lib_kwargs.get("crate_features", [])
        sibling = name + "_" + suffix
        variant = dict(lib_kwargs, crate_features = features + extra_features, visibility = visibility)
        _space_rust_library(
            name = sibling,
            **_with_kind_test_hooks(sibling, variant)
        )
        lib_kwargs = _with_isolated_feature_variant(lib_kwargs, features, extra_deps)
    if context_excluded_dep_prefixes:
        lib_kwargs = dict(lib_kwargs)
        for key in ["deps", "aliases"]:
            if not lib_kwargs.get(key):
                continue
            if type(lib_kwargs[key]) != ("list" if key == "deps" else "dict"):
                fail("context exclusions require non-configurable " + key)
            choices = {"//conditions:default": lib_kwargs[key]}
            for config, prefixes in context_excluded_dep_prefixes.items():
                choices[config] = _with_isolated_feature_variant(lib_kwargs, [], prefixes)[key]
            lib_kwargs[key] = select(choices)
    _space_rust_library(name = name, **_with_kind_test_hooks(name, lib_kwargs, context_crate_features))
    for suffix, features, excluded_dep_prefixes in _ISOLATED_FEATURE_VARIANTS.get((native.package_name(), name), ()):
        _space_rust_library(
            name = name + "_" + suffix,
            **_with_isolated_feature_variant(linted, features, excluded_dep_prefixes)
        )
    if name == "lib" and native.package_name() in _TEST_HOOKS_LIBRARY_PACKAGES:
        test_hooks_kwargs = dict(_with_test_hooks_deps(linted, strict = True))
        tags = list(test_hooks_kwargs.get("tags") or [])
        if "manual" not in tags:
            tags.append("manual")
        test_hooks_kwargs["tags"] = tags
        test_hooks_kwargs["testonly"] = True
        _space_rust_library(name = "lib_test_hooks", **test_hooks_kwargs)

# A copy of a service binary built as `--config=kind-test-hooks` builds it.
# buildifier: disable=unused-variable
kind_test_hooks_filegroup, _test_hooks_filegroup_internal = (
    with_cfg(native.filegroup)
        .set(Label("//bazel/core:kind_test_hooks"), True)
        .build()
)

# Integration tests that launch their package's binary and need it built with
# `test-hooks`, which Cargo's `required-features` gives them.
_TEST_HOOKS_BINARY_TESTS = {
    ("crates/l50_app/node/ctl/svc", "integration_handoff"): "space-nodectl-svc",
}

def _with_test_hooks_binary(name, kwargs):
    binary = _TEST_HOOKS_BINARY_TESTS.get((native.package_name(), name))
    if not binary:
        return kwargs
    plain = ":" + binary
    hooked = plain + "_test_hooks"
    kind_test_hooks_filegroup(
        name = binary + "_test_hooks",
        testonly = True,
        srcs = [plain],
    )

    # The test compiles against the binary's runfiles path only. As a compile
    # input, rules_rust would link the copy to where the plain binary is built.
    updated = dict(kwargs)
    updated["data"] = [hooked if label == plain else label for label in kwargs.get("data") or []]
    updated["compile_data"] = [label for label in kwargs.get("compile_data") or [] if label != plain]
    updated["rustc_env"] = {
        key: value.replace("$(rootpath " + plain + ")", native.package_name() + "/" + binary)
        for key, value in (kwargs.get("rustc_env") or {}).items()
    }
    return updated

def space_rust_binary(name, context_crate_features = None, **kwargs):
    _register_crate_sources()
    _space_rust_binary(name = name, **_with_kind_test_hooks(name, _with_lint_config(kwargs), context_crate_features))

_FIRECRACKER_EXEC_PROPERTIES = {
    "test.workload-isolation-type": "firecracker",
    "test.recycle-runner": "true",
}

_FIRECRACKER_DOCKER_EXEC_PROPERTIES = {
    "test.workload-isolation-type": "firecracker",
    "test.recycle-runner": "true",
    "test.init-dockerd": "true",
    "test.dockerNetwork": "on",
}

_PRIVILEGED_RBE_DEFAULT_ENV = {
    "AWS_EC2_METADATA_DISABLED": "true",
    "NEXTEST": "1",
    "SPACE_CI_REQUIRE_TEST_PRIVILEGE": "1",
}

_PRIVILEGED_BTRFS_ENV_INHERIT = [
    "SPACE_CI_REQUIRE_TEST_PRIVILEGE",
    "SPACE_TEST_EXECUTION_PRIVATE_CGROUP_NS",
    "SPACE_TEST_BTRFS_DIR",
    "SPACE_NOCOW_TEST_BTRFS_DIR",
    "SPACE_NODEMGR_TEST_BTRFS_DIR",
    "SPACE_NODEMGR_RECEIVE_TEST_BTRFS_DIR",
    "SPACE_TEST_DISK_TMPDIR",
]

def _privileged_rbe_exec_properties(tags, existing):
    props = dict(
        _FIRECRACKER_DOCKER_EXEC_PROPERTIES if "requires-docker" in tags else _FIRECRACKER_EXEC_PROPERTIES,
    )
    if existing:
        props.update(existing)
    return props

def _privileged_rbe_env(existing):
    env = dict(_PRIVILEGED_RBE_DEFAULT_ENV)
    if existing:
        env.update(existing)
    return env

def _unprivileged_env(existing):
    # Ordinary OCI workers may have uid 0 without the privileges of a VM.
    return dict(existing or {}, SPACE_CI_REQUIRE_TEST_PRIVILEGE = "unprivileged")

def _merge_env_inherit(existing, extra):
    merged = list(existing or [])
    for var in extra:
        if var not in merged:
            merged.append(var)
    return merged

def _extra_env_inherit(tags):
    extra = []
    if "privileged-btrfs" in tags:
        extra.extend(_PRIVILEGED_BTRFS_ENV_INHERIT)
    if "requires-docker" in tags:
        extra.append("DOCKER_HOST")
    if "no-remote-exec" in tags:
        extra.append("SPACE_RUNNER_FINGERPRINT")
    return extra

def _with_include_ignored(args):
    updated = list(args or [])
    if "--include-ignored" not in updated:
        updated.append("--include-ignored")
    return updated

_RAW_BINARY_EXCLUDED_TAGS = (
    "local",
    "no-remote",
    "no-remote-exec",
)

def _raw_test_binary_tags(tags):
    # Execution-locality tags belong on the outer test runner target, not on
    # the private manual `_<name>_raw` rust_test binary, so compiling and
    # linking the test binary remains eligible for RBE.
    raw_tags = [tag for tag in tags if tag not in _RAW_BINARY_EXCLUDED_TAGS]
    if "manual" not in raw_tags:
        raw_tags.append("manual")
    return raw_tags

def _nonroot_test(name, binary, kwargs, companion, services = None, data = None, env = None):
    """Reuse a privileged test binary on RBE without granting the test root."""
    if not _DEV_TEST_RULES_ENABLED:
        return
    inputs = [binary, ":Cargo.toml", "//:.config/nextest.toml", "//bazel:nonroot_runner"]
    args = [
        "$(rlocationpath //bazel:nonroot_runner)",
        "--binary=$(rlocationpath %s)" % binary,
        "--manifest=$(rlocationpath :Cargo.toml)",
        "--nextest=$(rlocationpath //:.config/nextest.toml)",
        "--target=" + name,
    ]

    props = dict(_FIRECRACKER_EXEC_PROPERTIES) if companion.firecracker else {}
    if companion.install_root:
        if companion.firecracker:
            fail("The installation fixture requires a disposable OCI sandbox")
        args.append("--node-fixture")
    else:
        props["test.dockerUser"] = "buildbuddy"
    for tool in companion.path_tools:
        inputs.append(tool)
        args.append("--tool=$(rlocationpath %s)" % tool)
    attrs = {
        "name": "nonroot_" + name,
        "args": args + list(kwargs.get("args") or []),
        "data": inputs + list(data or []),
        "env": _prefix_manifest_dir(_unprivileged_env(env or kwargs.get("env"))),
        "exec_properties": props,
        "tags": ["unprivileged-rust"],
        "timeout": kwargs.get("timeout") or _DEFAULT_TEST_TIMEOUT,
        "visibility": kwargs.get("visibility"),
    }
    if services:
        # rules_itest propagates the test's runfiles, but only directly named
        # files from data. Keep the Python launcher and its runtime together.
        wrapper = "_nonroot_" + name + "_wrapper"
        _sh_test(
            name = wrapper,
            srcs = ["//bazel/itest:service_test_wrapper.sh"],
            data = inputs,
            tags = ["manual"],
            visibility = ["//visibility:private"],
            deps = ["@rules_shell//shell/runfiles"],
        )
        _service_test(test = ":" + wrapper, services = services, **attrs)
    else:
        _sh_test(
            srcs = ["//bazel/itest:service_test_wrapper.sh"],
            deps = ["@rules_shell//shell/runfiles"],
            **attrs
        )

def _service_backed_rust_test(name, needs_pg, needs_redis, is_priv_rbe, companion, **kwargs):
    if not _DEV_TEST_RULES_ENABLED:
        return
    tags = list(kwargs.get("tags") or [])
    is_priv_btrfs = "privileged-btrfs" in tags
    raw_name = "_" + name + "_raw"
    wrapper_name = "_" + name + "_wrapper"

    raw_kwargs = dict(kwargs)
    raw_kwargs["tags"] = _raw_test_binary_tags(tags)
    raw_kwargs["visibility"] = ["//visibility:private"]
    raw_kwargs.pop("exec_properties", None)
    raw_kwargs.pop("env_inherit", None)
    raw_kwargs.pop("shard_count", None)
    _space_rust_test(name = raw_name, **raw_kwargs)

    _sh_test(
        name = wrapper_name,
        srcs = ["//bazel/itest:service_test_wrapper.sh"],
        data = [":" + raw_name],
        tags = ["manual"],
        visibility = ["//visibility:private"],
        deps = ["@rules_shell//shell/runfiles"],
    )

    services = []
    itest_env = _privileged_rbe_env(kwargs.get("env")) if is_priv_rbe else dict(kwargs.get("env") or {})
    if is_priv_btrfs and "AWS_EC2_METADATA_DISABLED" not in itest_env:
        itest_env["AWS_EC2_METADATA_DISABLED"] = "true"
    extra_service_data = []
    if needs_pg:
        services.append("//bazel/itest:postgres_setup")
        itest_env["SPACE_ITEST_POSTGRES_LABEL"] = "//bazel/itest:postgres"
        if native.package_name() == "crates/l30_storage/db/migrate":
            services.append("//bazel/itest:bare_postgres")
            itest_env["SPACE_ITEST_BARE_POSTGRES_LABEL"] = "//bazel/itest:bare_postgres"
            itest_env["SPACE_ITEST_POSTGRES_LAUNCHER"] = "$(rlocationpath //bazel/itest:postgres_launcher)"
            itest_env["SPACE_ITEST_POSTGRES_INITDB"] = "$(rlocationpath //bazel/itest:postgres_initdb)"
            itest_env["SPACE_ITEST_POSTGRES_BIN"] = "$(rlocationpath //bazel/itest:postgres_bin)"
            extra_service_data.extend([
                "//bazel/itest:postgres_all_files",
                "//bazel/itest:postgres_bin",
                "//bazel/itest:postgres_initdb",
                "//bazel/itest:postgres_launcher",
            ])
    if needs_redis:
        services.append("//bazel/itest:redis")
        itest_env["SPACE_ITEST_REDIS_LABEL"] = "//bazel/itest:redis"
    if "service-redis-cluster" in tags:
        services.append("//bazel/itest:redis_cluster")
        itest_env["SPACE_ITEST_REDIS_CLUSTER_LABEL"] = "//bazel/itest:redis_cluster"

    user_args = list(kwargs.get("args") or [])
    user_data = kwargs.get("data")
    service_data = [":" + raw_name] + extra_service_data + (list(user_data) if type(user_data) == "list" else [])
    if is_priv_rbe or is_priv_btrfs:
        _nonroot_test(
            name,
            ":" + raw_name,
            kwargs,
            companion,
            services = services,
            data = service_data[1:],
            env = itest_env,
        )

    service_kwargs = {
        "size": kwargs.get("size") or "medium",
    }
    for attr_name in ("timeout", "flaky", "shard_count", "visibility", "exec_properties"):
        if attr_name in kwargs and kwargs[attr_name] != None:
            service_kwargs[attr_name] = kwargs[attr_name]
    if is_priv_rbe:
        service_kwargs["exec_properties"] = _privileged_rbe_exec_properties(
            tags,
            service_kwargs.get("exec_properties"),
        )
    merged_env_inherit = _merge_env_inherit(kwargs.get("env_inherit"), _extra_env_inherit(tags))
    if merged_env_inherit:
        service_kwargs["env_inherit"] = merged_env_inherit

    service_tags = list(tags)
    if "itest-wrapper" not in service_tags:
        service_tags.append("itest-wrapper")

    _service_test(
        name = name,
        test = ":" + wrapper_name,
        services = services,
        data = service_data,
        args = ["$(rlocationpath :" + raw_name + ")"] + user_args,
        env = _prefix_manifest_dir(itest_env),
        tags = service_tags,
        **service_kwargs
    )

    if native.package_name() == "crates/l40_api/snapshot/retention" and name == "unit_test":
        main_only_env = dict(itest_env)
        main_only_env["SPACE_CI_MAIN_ONLY_TESTS"] = "1"
        main_only_kwargs = dict(service_kwargs)
        main_only_kwargs.pop("shard_count", None)

        # The benchmark gets the `large` budget, not the unit test's.
        main_only_kwargs.pop("timeout", None)
        main_only_kwargs["size"] = "large"
        main_only_tags = list(service_tags)
        if "main-only" not in main_only_tags:
            main_only_tags.append("main-only")
        _service_test(
            name = "main_only_test",
            test = ":" + wrapper_name,
            services = services,
            data = service_data,
            args = [
                "$(rlocationpath :" + raw_name + ")",
                "--exact",
                "tests::postgres::benchmark_postgres_reconciler_current_and_week_policy",
            ],
            env = _prefix_manifest_dir(main_only_env),
            tags = main_only_tags,
            **main_only_kwargs
        )

def _private_cgroup_ns_rust_test(name, **kwargs):
    if not _DEV_TEST_RULES_ENABLED:
        return
    tags = list(kwargs.get("tags") or [])
    raw_name = "_" + name + "_raw"

    raw_kwargs = dict(kwargs)
    raw_kwargs["tags"] = _raw_test_binary_tags(tags)
    raw_kwargs["visibility"] = ["//visibility:private"]
    raw_kwargs.pop("exec_properties", None)
    _space_rust_test(name = raw_name, **raw_kwargs)

    user_data = kwargs.get("data")
    wrapper_data = [":" + raw_name] + (list(user_data) if type(user_data) == "list" else [])
    wrapper_env = _privileged_rbe_env(kwargs.get("env"))
    wrapper_env["SPACE_TEST_EXECUTION_PRIVATE_CGROUP_NS"] = "1"

    wrapper_kwargs = {
        "size": kwargs.get("size") or "medium",
    }
    for attr_name in ("timeout", "flaky", "shard_count", "visibility"):
        if attr_name in kwargs and kwargs[attr_name] != None:
            wrapper_kwargs[attr_name] = kwargs[attr_name]

    _sh_test(
        name = name,
        srcs = ["//bazel:privileged_rbe_wrapper.sh"],
        args = ["--private-cgroup-ns", "$(rlocationpath :" + raw_name + ")"] + _with_include_ignored(kwargs.get("args")),
        data = wrapper_data,
        env = _prefix_manifest_dir(wrapper_env),
        exec_properties = _privileged_rbe_exec_properties(tags, kwargs.get("exec_properties")),
        tags = tags,
        deps = ["@rules_shell//shell/runfiles"],
        **wrapper_kwargs
    )

def space_privileged_rbe_test_wrapper(name, test_target, args = None, default_filters = None, data = None, env = None, tags = None, **kwargs):
    """Wraps an existing Rust test binary to run privileged filters on Firecracker RBE.

    Args:
      name: Name of the wrapper test target.
      test_target: Label of the compiled Rust test binary to invoke.
      args: Extra arguments forwarded to the test binary.
      default_filters: Default libtest filter patterns used when the caller does not
        specify `--test_filter` or a positional filter.
      data: Additional runtime data dependencies.
      env: Additional environment variables merged with privileged RBE defaults.
      tags: Additional Bazel tags (always includes `privileged-rbe`).
      **kwargs: Additional `sh_test` attributes such as `size`, `timeout`, or `exec_properties`.
    """
    if not _DEV_TEST_RULES_ENABLED:
        return
    merged_tags = list(tags or [])
    if "privileged-rbe" not in merged_tags:
        merged_tags.append("privileged-rbe")
    merged_data = [test_target] + list(data or [])
    if default_filters:
        # This split wrapper has no nonroot companion. Validate its own
        # libtest filters against the compiled inventory without running tests.
        _sh_test(
            name = name + "_filters_test",
            srcs = ["//bazel/itest:service_test_wrapper.sh"],
            args = [
                "$(rlocationpath //bazel:nonroot_runner)",
                "--binary=$(rlocationpath %s)" % test_target,
                "--manifest=$(rlocationpath :Cargo.toml)",
                "--nextest=$(rlocationpath //:.config/nextest.toml)",
                "--target=unit_test",
            ] + ["--check-filter=" + pattern for pattern in default_filters],
            data = [test_target, ":Cargo.toml", "//:.config/nextest.toml", "//bazel:nonroot_runner"],
            size = "small",
            target_compatible_with = ["@platforms//os:linux"],
            deps = ["@rules_shell//shell/runfiles"],
        )
    wrapper_args = []
    for pattern in (default_filters or []):
        wrapper_args.extend(["--default-filter", pattern])
    wrapper_args.append("$(rlocationpath " + test_target + ")")
    wrapper_args.extend(_with_include_ignored(args))
    _sh_test(
        name = name,
        srcs = ["//bazel:privileged_rbe_wrapper.sh"],
        args = wrapper_args,
        data = merged_data,
        env = _prefix_manifest_dir(_privileged_rbe_env(env)),
        exec_properties = _privileged_rbe_exec_properties(merged_tags, kwargs.pop("exec_properties", None)),
        tags = merged_tags,
        deps = ["@rules_shell//shell/runfiles"],
        **kwargs
    )

def archcheck_workspace_test(name, binary, repository_test = False, **kwargs):
    """Runs the archcheck CLI or its Rust tests against a staged Cargo workspace.

    Args:
      name: Public test name.
      binary: Executable label.
      repository_test: Run a libtest harness instead of the CLI.
      **kwargs: Additional sh_test attributes.
    """
    if not _DEV_TEST_RULES_ENABLED:
        return
    _sh_test(
        name = name,
        srcs = ["//bazel:archcheck_test.sh"],
        args = ["--repository-test"] if repository_test else [],
        data = [
            "//:ARCHITECTURE.toml",
            "//:Cargo.lock",
            "//:Cargo.toml",
            "//:architecture-baseline.toml",
            "//:db_inputs",
            "//:workspace_crate_sources",
            binary,
            "@rules_rust//rust/toolchain:current_cargo_files",
            "@rules_rust//rust/toolchain:current_rustc_files",
        ],
        env = _unprivileged_env({
            "ARCHCHECK_RLOCATION": "$(rlocationpath %s)" % binary,
            "CARGO_RLOCATION": "$(rlocationpath @rules_rust//rust/toolchain:current_cargo_files)",
            "CARGO_TOML_RLOCATION": "$(rlocationpath //:Cargo.toml)",
            "RUSTC_RLOCATION": "$(rlocationpath @rules_rust//rust/toolchain:current_rustc_files)",
        }),
        deps = ["@rules_shell//shell/runfiles"],
        **kwargs
    )

def space_rust_path_test(name, test, path_tools, args, env = None, **kwargs):
    """Run a selection of a same-package path_tools test without rebuilding it.

    Args:
      name: Name of the new test.
      test: Name of the space_rust_test declaring the shared binary.
      path_tools: Executable labels whose directories are prepended to PATH.
      args: Arguments for this invocation of the test binary.
      env: Runtime environment for this invocation.
      **kwargs: Additional sh_test attributes, except shard_count. A
        `--test_filter` is passed to the binary as a libtest filter.
    """
    if not _DEV_TEST_RULES_ENABLED:
        return
    if kwargs.get("shard_count"):
        fail("space_rust_path_test runs every selected case in one process and cannot shard; remove shard_count from " + name)
    binary = ":_" + test + "_raw"
    test_env = dict(_prefix_manifest_dir(env or {}))
    test_env["SPACE_BAZEL_FORWARD_TEST_FILTER"] = "1"
    test_env["SPACE_BAZEL_SYSTEM_TOOLS_RLOCATIONS"] = " ".join(["$(rlocationpaths %s)" % tool for tool in path_tools])
    _sh_test(
        name = name,
        srcs = ["//bazel/system_tools:system_tools.sh"],
        args = ["$(rlocationpath %s)" % binary] + list(args),
        data = [binary] + list(path_tools),
        env = test_env,
        deps = ["@rules_shell//shell/runfiles"],
        **kwargs
    )

def space_rust_test(name, nonroot_firecracker = False, nonroot_install_root = False, nonroot_path_tools = (), doc_test_flags = [], variant_doc_test_visibility = {}, privileged_filters = (), path_tools = (), **kwargs):
    """Declares a Rust test target, wrapping service-backed and Firecracker RBE tests.

    Args:
      name: Name of the test target.
      nonroot_firecracker: Run the unprivileged companion in a Firecracker
        microVM instead of the default OCI container.
      nonroot_install_root: Prepare an empty root-owned /space in disposable
        OCI isolation, then drop privileges before running the companion.
      nonroot_path_tools: Tool labels to add to the companion's PATH in order.
      doc_test_flags: Extra rustdoc flags for the package doctest generated
        by unit_test.
      variant_doc_test_visibility: Map from isolated feature variant suffix
        to a visibility list for its otherwise private doctest.
      privileged_filters: Libtest substrings reserved for a separate privileged
        wrapper and restored by the local privileged runner.
      path_tools: Executable labels whose runfile directories are prepended
        to PATH for a standalone test, including after changing directory.
      **kwargs: Additional attributes forwarded to `rust_test` and, for
        `service-postgres` / `service-redis` / `service-redis-cluster` /
        `private-cgroup-ns` targets,
        their outer wrapper test.
    """
    _register_crate_sources()
    if name == "unit_test":
        _space_rust_doc_tests(kwargs, doc_test_flags, variant_doc_test_visibility)
    kwargs = _with_test_hooks_binary(name, kwargs)
    kwargs = _with_flaky(name, _with_test_timeout(name, _with_test_data(name, _with_test_hooks_deps(_with_lint_config(kwargs)))))
    tags = list(kwargs.get("tags") or [])
    needs_pg = "service-postgres" in tags
    needs_redis = "service-redis" in tags
    needs_redis_cluster = "service-redis-cluster" in tags
    is_priv_rbe = "privileged-rbe" in tags
    is_priv_btrfs = "privileged-btrfs" in tags
    if not is_priv_rbe and not is_priv_btrfs:
        kwargs["env"] = _unprivileged_env(kwargs.get("env"))
    if privileged_filters:
        kwargs["args"] = list(kwargs.get("args") or []) + ["--skip=" + f for f in privileged_filters]
        kwargs["env"] = dict(kwargs.get("env") or {}, SPACE_PRIVILEGED_TEST_FILTERS = "\n".join(privileged_filters))
    if path_tools:
        if not _DEV_TEST_RULES_ENABLED:
            return
        if any([tag.startswith("service-") or tag.startswith("privileged-") for tag in tags]):
            fail("path_tools is only supported on standalone Rust tests")
        if kwargs.get("shard_count"):
            fail("path_tools tests run every selected case in one process and cannot shard; remove shard_count from " + name)
        raw_name = "_" + name + "_raw"
        _space_rust_test(
            name = raw_name,
            **dict(kwargs, tags = _raw_test_binary_tags(tags), visibility = ["//visibility:private"])
        )
        space_rust_path_test(
            name = name,
            test = name,
            path_tools = path_tools,
            args = kwargs.get("args") or [],
            env = kwargs.get("env"),
            flaky = kwargs.get("flaky"),
            size = kwargs.get("size"),
            tags = tags,
            timeout = kwargs.get("timeout"),
            visibility = kwargs.get("visibility"),
            exec_properties = kwargs.get("exec_properties"),
            env_inherit = kwargs.get("env_inherit"),
        )
        return
    companion = struct(
        firecracker = nonroot_firecracker,
        install_root = nonroot_install_root,
        path_tools = nonroot_path_tools,
    )
    if "archcheck-workspace" in tags:
        raw_name = "_" + name + "_raw"
        _space_rust_test(
            name = raw_name,
            **dict(kwargs, tags = _raw_test_binary_tags(tags), visibility = ["//visibility:private"])
        )
        archcheck_workspace_test(
            name = name,
            binary = ":" + raw_name,
            repository_test = True,
            tags = tags,
            visibility = kwargs.get("visibility"),
        )
        return
    if needs_pg or needs_redis or needs_redis_cluster:
        _service_backed_rust_test(name, needs_pg, needs_redis, is_priv_rbe, companion, **kwargs)
        return
    if is_priv_rbe and "private-cgroup-ns" in tags:
        _private_cgroup_ns_rust_test(name, **kwargs)
        _nonroot_test(name, ":_" + name + "_raw", kwargs, companion)
        return
    if is_priv_btrfs or is_priv_rbe:
        _nonroot_test(name, ":" + name, kwargs, companion)
    extra_env_inherit = _extra_env_inherit(tags)
    if is_priv_rbe:
        rbe_kwargs = dict(kwargs)
        rbe_kwargs["args"] = _with_include_ignored(rbe_kwargs.get("args"))
        rbe_kwargs["env"] = _prefix_manifest_dir(_privileged_rbe_env(rbe_kwargs.get("env")))
        rbe_kwargs["exec_properties"] = _privileged_rbe_exec_properties(
            tags,
            rbe_kwargs.get("exec_properties"),
        )
        if extra_env_inherit:
            rbe_kwargs["env_inherit"] = _merge_env_inherit(rbe_kwargs.get("env_inherit"), extra_env_inherit)
        _space_rust_test(name = name, **rbe_kwargs)
        return
    if is_priv_btrfs or extra_env_inherit:
        local_kwargs = dict(kwargs)
        if is_priv_btrfs:
            local_env = dict(local_kwargs.get("env") or {})
            if "AWS_EC2_METADATA_DISABLED" not in local_env:
                local_env["AWS_EC2_METADATA_DISABLED"] = "true"
            local_kwargs["env"] = _prefix_manifest_dir(local_env)
        if extra_env_inherit:
            local_kwargs["env_inherit"] = _merge_env_inherit(local_kwargs.get("env_inherit"), extra_env_inherit)
        _space_rust_test(name = name, **local_kwargs)
        return
    _space_rust_test(name = name, **kwargs)
    for suffix, features, excluded_dep_prefixes in _ISOLATED_FEATURE_VARIANTS.get((native.package_name(), name), ()):
        variant = _with_isolated_feature_variant(kwargs, features, excluded_dep_prefixes)
        if name.startswith("integration_"):
            # A feature-selected integration test must link the matching library.
            variant["deps"] = [":lib_" + suffix if dep == ":lib" else dep for dep in variant["deps"]]
        _space_rust_test(
            name = name + "_" + suffix,
            **variant
        )

# @rules_rs//rs:rust_proc_macro.bzl exports a Starlark function rather than a
# rule, so it cannot supply inherit_attrs to a symbolic macro.
def space_rust_proc_macro(name, srcs, visibility = None, version = _WORKSPACE_VERSION, **kwargs):
    _register_crate_sources()
    _emit_error_policy_test(name, visibility, srcs)
    _rust_proc_macro(
        name = name,
        srcs = srcs,
        version = version,
        visibility = visibility,
        **_with_manifest_dir(_with_lint_config(kwargs), "rustc_env")
    )

# @rules_rs//rs:cargo_build_script.bzl exports a Starlark wrapper function
# rather than a rule, so it cannot supply inherit_attrs to a symbolic macro.
def space_cargo_build_script(name, visibility = None, version = _WORKSPACE_VERSION, **kwargs):
    _cargo_build_script(
        name = name,
        version = version,
        visibility = visibility,
        **_with_manifest_dir(kwargs, "build_script_env")
    )
