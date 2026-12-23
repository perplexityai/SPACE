
# Develop the SPACE CI pipeline

GitHub Actions workflows live in `.github/workflows/`; shared runners live in
`ci/scripts/`. Pull CI, the merge queue and Main CI build and test through the
Bazel lanes they call (`bazel-ci.yml`, `bazel-host-tests-ci.yml`,
`bazel-rust-static-ci.yml` and the other `bazel-*-ci.yml` workflows), and
`.github/actions/bazel-diff-gate` skips a host-runner lane whose targets a
change cannot affect. The Kind systemtests run as blocking Bazel targets
(`bazel-kind-matrix-ci.yml`, `bazel-kind-direct-ci.yml`;
`bazel/systemtest/README.md`). CI does not run Cargo, nextest or the old shell
runners to test the tree; `bazel/AGENTS.md` describes how to add or change a
lane, where a new check belongs, and the local commands.

Main CI runs `//ci/scripts:infra_images` to refresh the mirror with `crane`
and publish the Kind node image with `oci_push`; its `publish-images` job pushes
the service images through the `//docker:push_*` targets that
`bazel-main-artifacts-ci.yml` built and tested. Registry writes happen outside
cacheable actions. Bazel Kind uses service tarballs and a seed rootfs built by Bazel,
not a BuildKit registry layer cache.

Every third-party image GitHub CI pulls or builds from is listed in
`ci/mirrored-images.txt`, pinned by digest: the test containers, the SDK
check's generator, the Dockerfile bases, the Kind charts' images, and the
observability backends' images. Main
pushes copy any new digest
to `ghcr.io/perplexityai/space-ci-mirror`. Jobs take it from there through
`ci/scripts/mirror-images.sh`: `pull` for images a tool runs, and
`build-contexts` for Dockerfile bases, which overrides a `FROM` image in GitHub
CI only (`SPACE_CI_IMAGE_MIRROR`) and leaves the Dockerfiles unchanged for the
private pipeline. Both fall back to the source. When a Dockerfile, chart or
tool changes an image, change its line there too.

Rust CI checks run under Bazel:

- `bazel-rust-static-ci.yml` runs the `rustfmt` and Clippy aspects over
  `//crates/...`, the error-policy and env-contract tests, the
  isolated-feature and Windows guest Clippy targets, archcheck, and the
  sbx-mgr dependency-graph and release-feature checks.
- `bazel-ci.yml` runs `bazel test --config=ci //...`: every Rust test target,
  including Postgres- and Redis-backed suites, whose servers `rules_itest`
  starts per test target or shard (`//bazel/itest`), and the `privileged-rbe`
  suites, which run in Firecracker microVMs on RBE.
- `bazel-host-tests-ci.yml` runs the privileged tests a microVM cannot host
  on the runner itself through `--run_under=//bazel:run_privileged_test`: the
  Rust btrfs suites (`//bazel:privileged_btrfs_rust_tests`, tagged
  `privileged-btrfs`), as root with `SPACE_CI_REQUIRE_TEST_PRIVILEGE=1`, and
  the seed ext4 population test (`privileged-ext4`), as root without it.

`.config/nextest.toml` stays the source of truth for which tests need root or
services: `//bazel:suite_parity_test` compares `bazel/rust_suites.bzl`
against its `privileged` group and Redis package overrides exactly, while
enforcing only a minimum count for `POSTGRES_BACKED_RUST_TESTS` (check
Postgres-backed membership separately); `//bazel:nonroot_runner` runs the
unprivileged complement of a privileged binary as a non-root user. Add a test
to the `privileged` group when it needs root, kernel capabilities, devices or
its own containers, and have it call `pplx_space_test_env::root_or_skip`:
ordinary Rust test targets and `nonroot_<name>` companions run with
`SPACE_CI_REQUIRE_TEST_PRIVILEGE=unprivileged`, so a root-only test missing
from the group fails there. When a test has distinct root and non-root
assertions, split it into separate tests so only the root case is in the
`privileged` group and calls `root_or_skip`.

Preserve the complete test inventory. `test:ci` in `.bazelrc` excludes only
the tags that need a host lane (each has its own workflow), `main-only`
(a separate step on main) and `external`; do not add a tag or narrow a
target pattern because local checks were enough for a focused change. Rust
test targets get Bazel's `short` timeout (60 s) unless their BUILD file sets
`timeout`; a target fails when its total run time exceeds its timeout.

Bazel rebuilds a crate when one of its declared inputs changes, and the
sandbox hides undeclared ones. A file a crate reads while compiling
(`include_str!`, `include_bytes!`, a build script's input) must be in the
target's `compile_data` or `build_script_data`, or the build fails in the
sandbox or on RBE.

A targeted local `cargo nextest run -p <crate>` for Postgres-backed tests also
needs `-p pplx-space-db-test-fixtures`: the run-scoped setup script in
`.config/nextest.toml` executes that crate's `space-nextest-postgres-setup`
binary and fails closed when the run didn't build it. Add `--all-features`
too: some test modules rely on dependency features (tokio's
`test-util`, for one) that only the workspace build unifies.

Postgres/Redis fixtures fail closed unless the run opts out with
`SPACE_TEST_DEPS_OPTIONAL=1`, and `bazel/itest/service_test_wrapper.sh` sets
`SPACE_CI_REQUIRE_TEST_DEPS=1`, which overrides an opt-out, so a Bazel
service-backed test never skips. An opted-out local run emits a
`SPACE-TEST-DEP-SKIP:` stderr marker for every skip and appends it to the
file named by `SPACE_TEST_DEP_SKIP_LOG` when set
(`crates/test_support/db/test/fixtures/src/lib.rs`); a configured log is
fail-closed. For local `cargo nextest` runs, the run-scoped Postgres setup in
`.config/nextest.toml` is fail-closed and the Redis setup
(`ci/scripts/setup-nextest-redis.sh`) is **deliberately fail-open**, falling
back to per-test containers. Do not weaken the fail-closed paths, and do not
"fix the asymmetry" by making the Redis setup fail-closed.

For deploy-phase template publishing use `$space-template-lifecycle`; for
post-deploy smoke triggering read [smoke testing](smoke-testing.md). Preserve
their ordering after Helm deploy and before validation.
