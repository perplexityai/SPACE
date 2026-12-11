"""Rust test suite groupings matching `.config/nextest.toml`."""

POSTGRES_BACKED_RUST_TESTS = [
    "//crates/l10_foundation/migration/checksums:unit_test",
    "//crates/l10_foundation/postgres/contention:unit_test",
    "//crates/l10_foundation/redis/limiter:unit_test",
    "//crates/l30_storage/accounts/store:unit_test",
    "//crates/l30_storage/admin/audit/store:unit_test",
    "//crates/l30_storage/byok/store:unit_test",
    "//crates/l30_storage/cluster/pool:unit_test",
    "//crates/l30_storage/cluster/trigger/queue:unit_test",
    "//crates/l30_storage/credential/injection/store:unit_test",
    "//crates/l30_storage/data/plane/session/store:unit_test",
    "//crates/l30_storage/db/migrate:unit_test",
    "//crates/l30_storage/direct/coordinator:unit_test",
    "//crates/l30_storage/direct/store:unit_test",
    "//crates/l30_storage/firewall/rules/store:unit_test",
    "//crates/l30_storage/node/execution/inventory/store:unit_test",
    "//crates/l30_storage/node/group/store:unit_test",
    "//crates/l30_storage/node/registration/store:unit_test",
    "//crates/l30_storage/node/status/store:unit_test",
    "//crates/l30_storage/node/template/inventory/store:unit_test",
    "//crates/l30_storage/node/test/fixtures:unit_test",
    "//crates/l30_storage/postgres/pool:unit_test",
    "//crates/l30_storage/public/operation/store:unit_test",
    "//crates/l30_storage/public/operation/test/fixtures:unit_test",
    "//crates/l30_storage/runtime/environment/catalog/store:unit_test",
    "//crates/l30_storage/runtime/environment/policy/store:unit_test",
    "//crates/l30_storage/runtime/upgrade/campaign/store:unit_test",
    "//crates/l30_storage/sandbox/admission/store:unit_test",
    "//crates/l30_storage/sandbox/portability:unit_test",
    "//crates/l30_storage/sandbox/quarantine/store:unit_test",
    "//crates/l30_storage/sandbox/store:unit_test",
    "//crates/l30_storage/sandbox/teardown:unit_test",
    "//crates/l30_storage/sandbox/test/fixtures:unit_test",
    "//crates/l30_storage/snapshot/store:unit_test",
    "//crates/l30_storage/snapshot/test/fixtures:unit_test",
    "//crates/l30_storage/template/release/original:unit_test",
    "//crates/l30_storage/template/release/store:unit_test",
    "//crates/l30_storage/template/store:unit_test",
    "//crates/l30_storage/template/test/fixtures:unit_test",
    "//crates/l40_api/accounts/auth:unit_test",
    "//crates/l40_api/api:unit_test",
    "//crates/l40_api/build/mgr/engine:integration_oci_public_api",
    "//crates/l40_api/build/mgr/engine:unit_test",
    "//crates/l40_api/cluster/controller/server:unit_test",
    "//crates/l40_api/cluster/reconciler:unit_test",
    "//crates/l40_api/credmgr/server:unit_test",
    "//crates/l40_api/data/plane/sessions:unit_test",
    "//crates/l40_api/federated/identity/resolver:unit_test",
    "//crates/l40_api/internal/api/server:integration_published_state",
    "//crates/l40_api/internal/api/server:unit_test",
    "//crates/l40_api/node/mgr/server:unit_test",
    "//crates/l40_api/public/operation/engine:unit_test",
    "//crates/l40_api/sandbox/admission:unit_test",
    "//crates/l40_api/sandbox/lifecycle:unit_test",
    "//crates/l40_api/snapshot/retention:unit_test",
    "//crates/l40_api/substrate/core:unit_test",
    "//crates/l40_api/substrate/direct:unit_test",
    "//crates/l40_api/substrate/kubernetes:unit_test",
    "//crates/l40_api/substrate/placement:unit_test",
    "//crates/l40_api/template/builds:unit_test",
    "//crates/l40_api/template/mgr/server:unit_test",
    "//crates/test_support/db/test/fixtures:integration_nextest_postgres",
    "//crates/test_support/db/test/fixtures:integration_nextest_postgres_raw",
    "//crates/test_support/db/test/fixtures:space-nextest-postgres-setup_test",
]

REDIS_BACKED_RUST_TESTS = [
    "//crates/l10_foundation/redis/limiter:unit_test",
    "//crates/l30_storage/sandbox/admission/store:unit_test",
    "//crates/l40_api/api:unit_test",
    "//crates/l40_api/sandbox/admission:unit_test",
]

PRIVILEGED_RUST_TESTS = [
    "//crates/l10_foundation/btrfs:unit_test",
    "//crates/l10_foundation/fs/verity:unit_test",
    "//crates/l10_foundation/netns:unit_test",
    "//crates/l10_foundation/nofollow/fs:unit_test",
    "//crates/l10_foundation/reflink:unit_test",
    "//crates/l30_storage/db/migrate:unit_test",
    "//crates/l40_api/build/mgr/engine:integration_oci_public_api",
    "//crates/l40_api/build/mgr/engine:unit_test",
    "//crates/l40_api/credmgr/server:unit_test",
    "//crates/l40_api/net/gateway/client:unit_test",
    "//crates/l40_api/net/gateway/server:unit_test",
    "//crates/l40_api/node/mgr/server:unit_test",
    "//crates/l40_api/node/runtime/core:unit_test",
    "//crates/l40_api/node/runtime/supervisor:unit_test",
    "//crates/l40_api/oci/image/mount:unit_test",
    "//crates/l40_api/sbx/mgr/server:unit_test",
    "//crates/l40_api/spaced/guest/execution:unit_test",
    "//crates/l40_api/spaced/guest/server:integration_it",
    "//crates/l40_api/spaced/guest/server:integration_worker_subprocess",
    "//crates/l40_api/spaced/guest/server:integration_worker_telemetry",
    "//crates/l40_api/spaced/guest/server:unit_test",
    "//crates/l40_api/spaced/guest/update:unit_test",
    "//crates/l40_api/template/mgr/server:unit_test",
    "//crates/l40_api/volmgr/server:unit_test",
    "//crates/l50_app/spaced/guest/worker:integration_embedding",
]

# Test targets built with `use_libtest_harness = False` (custom harness) that
# do not accept standard Rust libtest flags like `--include-ignored`.
CUSTOM_HARNESS_RUST_TESTS = [
    "//crates/l40_api/spaced/guest/server:integration_worker_subprocess",
    "//crates/l40_api/spaced/guest/server:integration_worker_telemetry",
    "//crates/l50_app/spaced/guest/worker:integration_embedding",
]

# Per-target extra CLI args for staged Rust test binaries.
RUST_TEST_EXTRA_ARGS = {
    "//crates/l40_api/spaced/guest/execution:unit_test": [
        # `StalledPlacement` tests intentionally block a forked child between
        # fork() and exec(), so running tests concurrently inside one libtest
        # process lets that child inherit sibling tests' O_CLOEXEC pipe FDs and
        # suppress POLLHUP in `slow_output_delivery_preserves_descendant_with_closed_output`.
        "--test-threads=1",
    ],
    "//crates/l40_api/spaced/guest/server:integration_worker_telemetry": [
        "--include-ignored",
    ],
}

# Helper binaries invoked at runtime via `CARGO_BIN_EXE_*` by targets in the
# service-backed and privileged suites.
SERVICE_AND_PRIVILEGED_HELPER_BINS = [
    "//crates/l50_app/spaced/guest/worker:spaced-filesystem-worker",
    "//crates/test_support/db/test/fixtures:space-nextest-postgres-setup",
]
