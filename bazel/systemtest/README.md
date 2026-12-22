# Bazel Kind Systemtests

SPACE builds Linux service binaries, OCI images, guest binaries, and Kind test
fixtures hermetically with Bazel and runs the Kind smoke suites through
`hermeticbuild/rules_systemtest`. This guide explains how the Bazel Kind stack
is wired, how to run it locally and in CI, and how to diagnose common failures.

For the underlying Kind cluster topology and Tilt-based inner loop, see
[Local SPACE on KinD](../../infra/space/kind/README.md) and
[Install and configure locally](../../docs/installation.md). For the typed
smoke scenario inventory itself, see
[Native API smoke coverage](../../docs/native-api-hardening.md). For measured
OCI/RBE build performance findings and rejected experiments, see
[`bazel/PERF_NOTES.md`](../PERF_NOTES.md).

## Architecture overview

Traditional Kind bring-ups compile Rust inside a Docker builder container on
each runner before assembling service images. The Bazel Kind stack splits that
work into two phases so compilation and image assembly stay hermetic, cached,
and reproducible:

1. **Hermetic build and verification (remote or local Bazel).** Bazel compiles
   all Linux x86_64 Rust and Go binaries, builds native C dependencies
   (`e2fsprogs`, `btrfs-progs`, `util-linux`), assembles OCI images with
   `rules_oci` and `rules_pkg`, and runs hermetic image verification
   (`container-structure-test` with `driver = "tar"` and
   [`bazel/verify_kind_artifacts.py`](../verify_kind_artifacts.py)). On CI,
   these actions execute on BuildBuddy RBE
   (`//platforms:buildbuddy_linux_x86_64`) via
   [`tools/buildbuddy.bazelrc`](../../tools/buildbuddy.bazelrc).
2. **Local host Kind execution (`rules_systemtest`).** The Kind cluster itself
   requires host KVM (`/dev/kvm`), Docker, device-mapper targets, and elevated
   `inotify`/`aio` sysctl limits, so the `systemtest` targets carry the
   `no-remote-exec` and `no-sandbox` tags and run with
   `--strategy=TestRunner=local` under `--config=kind`. They are not tagged
   `local`, which would also forbid caching their results (see
   [Result caching](#result-caching)). Bazel downloads the top-level OCI tarballs and binaries
   (`--remote_download_outputs=toplevel`), and the `rules_systemtest` fixture
   plugin loads them into the local Kind cluster without rebuilding inside
   Docker.

### Key `.bazelrc` configurations

Configured in [`.bazelrc`](../../.bazelrc):

- `--config=kind-release`: selects the same production Rust features as
  `--config=release` independently of stamping (`--//bazel/core:release_features=true`).
  It uses optimized `opt` compilation with Bazel-specific
  Kind settings — matching `docker/Dockerfile.rust-build-kind` on `lto=off`
  and `-Cstrip=symbols`, while overriding `codegen_units=64` (vs. 16 in the
  Docker build) and `-Copt-level=1` (vs. Cargo's release profile default) with
  `pipelined_compilation=True` and fast unoptimized exec-configuration build
  scripts to cut Kind CI compile time — and skipping redundant opt-mode Clippy
  and `rustfmt` aspects (already enforced by the primary Bazel CI job).
- `--config=kind`: composes `--nostamp` (see
  [Result caching](#result-caching)), `--config=kind-release`,
  `--remote_download_outputs=toplevel`, and `--strategy=TestRunner=local`.
- `--config=kind-direct`: alias for `--config=kind` for local Direct
  runs without test hooks. Direct CI uses `--config=kind-test-hooks`.
- `--config=kind-test-hooks`: composes `--config=kind` with
  `--//bazel/core:release_features=false` and `--//bazel/core:kind_test_hooks=true`
  to compile workspace `test-hooks` features
  into Kind Rust binaries and label OCI images with
  `space.pplx.net/kind-rust-build=test-hooks`.
- No config: the default filters in `.bazelrc` leave out every Kind target, even
  one named on the command line. `--config=kind`, `--config=kind-direct`, and
  `--config=kind-test-hooks` clear both filters (while `--config=kind-release`
  does not).
- `--config=ci`: CI test filter (`test:ci`) that excludes
  host-privileged tags (`-kind-direct`, `-kind-smoke`, `-kind-firewall-rules`,
  `-privileged-btrfs`, `-gateway-traffic`, `-guest-kernel`, `-external`) while
  keeping every public target visible to `bazel build //...` without `manual`
  tags.

To avoid pushing multi-hundred-megabyte uncompressed Docker-save tarballs into
remote CAS, [`.bazelrc`](../../.bazelrc) applies
`build --modify_execution_info=^OCITarball$=+no-remote-cache`. Individual OCI
layers and compiled binaries remain cached in remote CAS; only the final
`oci_load` / `oci_tarball` repackaging stays local to the build host.

## `rules_systemtest` and `kind_fixture.bzl`

The Kind systemtest targets live in [`BUILD.bazel`](./BUILD.bazel) and build on
`hermeticbuild/rules_systemtest`.

### Fixture rule, plugin, and runner

- **Fixture rule ([`kind_fixture.bzl`](./kind_fixture.bzl)).** `kind_cluster`
  is a `systemtest_fixture_rule` with
  `impl_id = "//bazel/systemtest:kind_cluster"`. It accepts `cluster_name`,
  `substrate`, `storage_credentials`, `telemetry_mode`,
  `observability_layout`, the bring-up tuning `api_max_surge`,
  `nodectl_poll_interval_secs`, `skip_ui` and `ci_image_mirror` (passed to
  `:stack` as `SPACE_KIND_API_MAX_SURGE`, `SPACE_KIND_NODECTL_POLL_INTERVAL_SECS`,
  `SPACE_KIND_SKIP_UI` and `SPACE_CI_IMAGE_MIRROR`), and `images_manifest`
  (`//docker:kind_service_images_manifest`). The Rust build mode is not an
  attribute: the plugin reads it from the manifest's `rust_build`, the mode its
  binaries were built in. Settings that shape the cluster belong here, not in
  the test's `env`.
- **Coordinator plugin ([`plugin/main.go`](./plugin/main.go), `:kind_plugin`).**
  Implements `CreateFixture`, `GetFixtureInfo`, and `DestroyFixture`:
  - Acquires an exclusive per-cluster lock and refuses to hijack an existing
    Kind cluster except through the CI precreation handoff described below.
  - Resolves `//docker:kind_service_images_manifest` from runfiles, verifies
    the SHA-256 digest of each OCI tarball, and stages the Bazel-built guest
    binaries (`spaced`, `spaced-svc`) into a directory passed via
    `SPACE_SEED_GUEST_BIN_DIR`.
  - Loads the [node tarballs](../kind_node/BUILD.bazel) by manifest-derived
    tag and pins the live cluster check to both verified Docker image IDs.
  - Runs [`:precreate`](precreate.sh) unless CI already did. For OTel
    fixtures this also loads the pinned backend images onto the nodes. After node
    registration, [`:stack`](stack.py) renders packaged charts with Helm,
    imports the verified images, applies each batch as its own images and
    prerequisites become ready, and waits on
    rollouts, migration, seed publication, node publication and live checks.
  - Installs observability alongside the stack and requires both to succeed
    before granting the lease. Only tests that query these backends wait
    on the private port-forward readiness receipt. Compare `[kind-stage]`
    lines in the precreation and provisioning logs; stages can overlap.
    Stack substeps log Unix start times and elapsed seconds, including any
    wait for the images in that batch.
  - Both precreation paths reserve loopback ports 8333 (S3) and 3000 (UI)
    on the infra node alongside 8080 and 8090. The fixture maps them to
    NodePort Services so connections follow replacement pods. The developer
    template leaves 8333 and 3000 to Tilt.
  - Emits two schema blobs: `systemtest.ports` (API and data-plane host/port)
    and `space.kind.cluster` (`cluster_name`, `substrate`, `rust_build`,
    `storage_credentials`, `telemetry_mode`, `kubeconfig`, `api_url`,
    `data_plane_url`).
  - Rolls back provisioning failures on clusters it creates. A failed CI
    handoff leaves the precreated cluster for diagnostics and refuses to
    replay deployment on it. On `DestroyFixture` it stops its own
    subprocesses and runs `kind delete cluster` unless
    `SPACE_KIND_SKIP_TEARDOWN=1` is set (used on ephemeral CI runners to save
    teardown time and preserve logs for diagnostic collection).
- **Custom runner ([`runner/main.go`](./runner/main.go)).** Wraps the upstream
  `rules_systemtest` runner with `kindEnvHook`, which extracts both
  `systemtest.ports` (`<FIXTURE>_<PORT>_HOST`, `<FIXTURE>_<PORT>_PORT`) and
  `space.kind.cluster` (`KUBECONFIG`, `SPACE_KIND_CLUSTER`,
  `SPACE_KIND_SUBSTRATE`, `SPACE_KIND_RUST_BUILD`,
  `SPACE_KIND_STORAGE_CREDENTIALS`, `SPACE_KIND_TELEMETRY_MODE`,
  `SPACE_API_URL`, `SPACE_DATA_PLANE_URL`) into the inner test process
  environment, so the smoke's `SKIP_BOOTSTRAP=1` checks compare the cluster
  with the settings it was actually brought up with.

### Cluster fixtures and test targets

| Fixture | Substrate | Credentials | Telemetry | Test target(s) |
| --- | --- | --- | --- | --- |
| `:kind_direct_cluster` | `direct` | `static` | `off` | `//bazel/systemtest:kind_direct_smoke_shard_{1..5}_test` (5 shards; the `:kind_direct_smoke_test` suite runs all five) |
| `:kind_kubernetes_cluster` | `kubernetes` | `exchange` | `otel` | `//bazel/systemtest:kind_smoke_shard_{1..14}_test` (14 shards) |
| `:kind_kubernetes_no_telemetry_cluster` | `kubernetes` | `exchange` | `off` | `//bazel/systemtest:kind_firewall_rules_*_test` (`controller_and_wakeup_faults_are_safe`, `held_wakeup_fails_at_max_attempts`, `node_manager_crashes_are_safe`, `refused_install_stops_rollout`, and `rollout_proves_and_adopts` with `--config=kind-test-hooks`) |

The inner test scripts ([`kind_direct_smoke_test.sh`](./kind_direct_smoke_test.sh)
and [`kind_kubernetes_smoke_test.sh`](./kind_kubernetes_smoke_test.sh)) use the
standard Bazel Bash runfiles v3 boilerplate (`@rules_shell//shell/runfiles`) to
resolve `//docker:kind_service_images_manifest` and
`//space_smoke:space_smoke_bin`, validate the injected fixture variables, and
invoke `smoke-kind-typed.sh` (or `smoke-kind-e2e.sh` + `kind-typed-shard.sh`
for Kubernetes). On failure, they collect node diagnostics into
`TEST_UNDECLARED_OUTPUTS_DIR` via
`infra/space/kind/scripts/collect-failure-telemetry.py`.

### Declared host inputs

The Kind tests need host Docker, KVM and system tools, but execute from
runfiles rather than a checkout. Both inner test binaries list
`_KIND_HOST_DATA` as `data`:

- [`//:kind_host_inputs`](../../BUILD.bazel) supplies shared runtime inputs:
  `infra/space/kind/**`, `infra/space/observability/**`, the smoke entry scripts
  and their libraries, and the CI helper scripts the jobs call.
- [`kind_host_salt.txt`](./kind_host_salt.txt) is either a legacy manual salt
  (e.g. `1` on GitHub-hosted runners) or an optional pinned 64-character
  SHA-256 `SPACE_RUNNER_FINGERPRINT`. `.github/actions/setup-buildbuddy` exports
  `SPACE_RUNNER_FINGERPRINT` on every Bazel CI job (reading
  `/etc/space-runner-fingerprint` if stamped, or computing it live via
  `ci/scripts/runner-fingerprint.sh`), logs the canonical version manifest and
  `ImageOS`/`ImageVersion`, and `tools/ci/bazel.sh` tags BuildBuddy invocations
  with `RUNNER_FINGERPRINT` and `RUNNER_IMAGE_VERSION`. Every `no-remote-exec`
  host test includes `SPACE_RUNNER_FINGERPRINT` in `env_inherit`, so live host
  runtime drift on GitHub-hosted runners automatically busts the Bazel cache.
  When `kind_host_salt.txt` holds a 64-character SHA-256, `setup-buildbuddy`
  verifies the measured runtime fingerprint before Bazel runs and bumping it in
  a PR forces `bazel-diff` to re-run every Kind lane.
- `//bazel/systemtest/runner` is named because `bazel query` does not follow
  toolchain resolution.
- [`load-kind-nodes.sh`](./load-kind-nodes.sh), which the workflows `source`
  to load the Bazel-built node images before a test starts, so a change to it
  selects the Kind lanes and reruns them.

This makes `deps(//bazel/systemtest:<test>)` the single answer to "what does a
Kind run depend on". The `bazel-diff` gate uses those dependencies for
Kubernetes smoke, Direct and the `kind_firewall_rules_*_test` scenarios.
Changes to shared service images or the Kubernetes harness can select both
smoke and firewall. Declare new runtime inputs on the targets that consume
them. Nightly runs exercise all scenarios regardless of PR selection.

The list is measured. To re-measure it, age the access time of every checkout
file before the job starts, run the lane, and list the files whose access time
moved:

```bash
git status --porcelain >/dev/null && git config core.trustctime false
find . -path ./.git -prune -o -type f -exec touch -a -d '2000-01-01T00:00:00Z' {} +
# ... run the Kind lane ...
find . -path ./.git -prune -o -type f -newerat '2001-01-01T00:00:00Z' -print
```

Every tracked file in that list must be in `deps()` of the test, be a Bazel
configuration file (`MODULE.bazel`, `.bazelrc`, lockfiles, patches), or be a
workflow file.

The containerd shim is not on that list because bring-up does not build it. The
images manifest names `//shim:containerd-shim-space-v2`, the plugin resolves it
from runfiles and passes it to `infra/space/kind/scripts/install-shim.sh` as
`SPACE_SHIM_BIN`, and the script installs that binary as it is. A local Tilt run
without the plugin still builds the shim from `shim/` with the host Go
toolchain.

The guest binaries (`guest_bins`), the shim and the seed rootfs (`seed_rootfs`
with its `debugfs` and `e2fsck`) are required fields of the images manifest:
the plugin rejects a manifest without them, including under
`SPACE_SYSTEMTEST_DRY_RUN=1`, and always hands them to bring-up. There is no
fallback that takes Rust binaries from a `space-rust-build-kind:local` image.

A workflow step's `env` reaches a Kind test only for names in the target's
`env_inherit` (`SPACE_KIND_SKIP_TEARDOWN` and the precreate
handshake). Cluster name, substrate, storage credentials, telemetry and
observability settings come from the `kind_cluster` target, so the workflows do
not set them on the `bazel test` step.

### Result caching

A passing Kind test result can be reused. A run whose inputs match an earlier
passing run reports `(cached) PASSED` and never brings a cluster up. Pass
`--nocache_test_results` when you need the test to run, for example to inspect
a live cluster.

What decides a hit:

- Every declared input: the images, binaries and seed that Bazel builds,
  `_KIND_HOST_DATA` above, and `//:bazel_ci_config`, because the workflows
  prepare the host the tests run on.
- The test's `env` and the values of its `env_inherit` variables, which
  include `SPACE_RUNNER_FINGERPRINT` and `PATH`. Each shard is its own target,
  with its `SMOKE_SHARD` in `env`.

The commit is not an input. `--config=kind` sets `--nostamp`, so the images
carry `org.opencontainers.image.revision=unknown` and `/etc/space/build-git-sha`
holds `unknown`, and a commit that changes none of the inputs above reuses the
result. Three things keep it that way:

- [`image-provenance.py`](../../infra/space/kind/scripts/image-provenance.py)
  accepts an unstamped image when it is a tarball from the plugin's manifest
  (`import-tarball`), and still checks every running container against that
  tarball's config digest. A stamped tarball must still name the checkout's
  commit, and an image taken from the Docker daemon must still be stamped.
- The two `py_binary` targets in the Kind inputs
  (`//space_smoke:space_smoke_bin`, `//docker:space_cluster_smoke`) set
  `stamp = 0`, because a stamped `py_binary` records the build time.
- The commit must not decide a test's outcome. Bring-up still reads
  `git rev-parse HEAD` from the checkout, for the workloads' `service.version`;
  that names the run in telemetry and is not a declared input.

The unstamped worker image has no guest-update catalog, which only stamped
builds mint. The legacy Kind lanes have none either, and only `manual`-tier
scenarios need it.

Stamped images are still built and checked by
`bazel-main-artifacts-ci.yml` (`--config=release`).

What is in the key for the host runtime: `SPACE_RUNNER_FINGERPRINT` (computed
live by `ci/scripts/runner-fingerprint.sh`, or read from
`/etc/space-runner-fingerprint` if present), which hashes the OS release,
kernel, Docker, containerd, and host tool versions. On GitHub-hosted runners,
live computation automatically busts the cache on runtime drift, while
`setup-buildbuddy` logs the manifest and `tools/ci/bazel.sh` records
`RUNNER_FINGERPRINT` and `RUNNER_IMAGE_VERSION` in BuildBuddy metadata.
Optionally pinning a 64-character SHA-256 in
[`kind_host_salt.txt`](./kind_host_salt.txt) enforces that measured runtime
fingerprint before Bazel runs and turns a runner rollout into a git-tracked PR
that triggers `bazel-diff`.

Who writes a result: only a job that holds the BuildBuddy writer key, which
is bound to pushes to `main`. Kind Direct writes there; pull requests and
merge-queue runs read what `main` wrote. The Kind matrix and firewall shards
are read-only by design, so their results are never uploaded.

What a hit costs: Bazel has to assemble the service and node tarballs locally
before it can look the test up, because `OCITarball` is `no-remote-cache`.
Measured on one Kind Direct shard with a fresh Bazel server and output base,
where only the test result was in a local cache and every build action came
from BuildBuddy
([first run](https://github.com/perplexityai/SPACE/actions/runs/49837846245),
[second run](https://github.com/perplexityai/SPACE/actions/runs/49841552081)):

| Build | Same commit | New commit, identical tree |
| --- | --- | --- |
| Stamped, stamped `py_binary` | test ran again, 252.6 s | not measured |
| Stamped, `stamp = 0` | `(cached)`, 49.6 s | test ran again |
| Unstamped, `stamp = 0` (what `--config=kind` builds) | `(cached)`, 44.5 s and 38.2 s | `(cached)`, 30.7 s and 24.5 s |

The uncached test took 248.7 s to 272.9 s in the same jobs. The new-commit
figures are a lower bound: that step reused the Bazel server and a disk cache
the step before it had filled.

### Image loading (`kind-load-image.py`)

The fixture and the local developer loop share
[`infra/space/kind/scripts/kind-load-image.py`](../../infra/space/kind/scripts/kind-load-image.py)
for these operations:

- **Content-addressed config-digest tags.** On Docker's containerd image store,
  Docker reports the manifest digest as the image ID while each Kind node's CRI
  reports the config digest, causing `kind load` to re-copy every image on every
  run. `kind-load-image.py` resolves the OCI config digest (directly from the
  Bazel Docker-save tarball when `--tarball-manifest` is passed, or from
  `docker save`'s `manifest.json`), tags the image
  `<name>:tilt-<first 16 hex digits of config digest>`, and skips any node whose
  CRI already holds that config digest.
- **Placement-aware node targeting.** [`releases.py`](releases.py) records each pod
  template's `nodeSelector`, required node affinity, and `nodeName` in
  `SPACE_KIND_IMAGE_PLACEMENT`, so `kind-load-image.py` imports an image only
  onto Kind nodes that can actually schedule it.
- **Direct tarball import and tag salting.** When
  `SPACE_KIND_PREBUILT_TARBALLS_MANIFEST` is set by `kind_plugin`,
  `kind-load-image.py --tarball-manifest` imports the Bazel-built OCI tarball
  directly into each target node's containerd (`ctr`), bypassing a redundant
  `docker load` + `docker save` round-trip. An optional `--tag-salt-file` mixes
  a generation hash (such as a staged seed generation) into the `:tilt-<hash>`
  tag so Tilt re-runs jobs when external staged data changes.

### Seed publishing (`space-seed-publish` OCI)

The `space-seed-publish` job uploads the seed template (`rootfs.ext4`,
`metadata.json`, `manifest.json`) to the in-cluster object store and registers
the release with `ClusterApi` via
[`infra/space/kind/scripts/seed-publish-entry.sh`](../../infra/space/kind/scripts/seed-publish-entry.sh).

In the Bazel-native packaging (`//docker:kind_seed_publish_image` in
[`docker/BUILD.bazel`](../../docker/BUILD.bazel)):

- The OCI image is assembled hermetically on `@oci_python_3_14_slim` with
  `ca-certificates`, `//bazel/worker:aws_cli_layer`, `//bazel:grpcurl_bin`,
  `//:proto_inputs` under `/opt/space/proto`, and `seed-publish-entry.sh` +
  `manifest_execution_to_proto.py` under `/opt/space/bin`.
- Rather than baking a ~1.5 GiB `rootfs.ext4` into a Docker layer,
  `infra/space/kind/scripts/stage-seed-on-infra.sh` atomically copies the
  host-built `rootfs.ext4`, `metadata.json`, and `manifest.json` into
  `/var/lib/space-seed` on Kind nodes labeled `space.pplx.net/infra=true` and
  writes a `.staged-generation` hash derived from `manifest.json` and
  `metadata.json` (since `manifest.json` already contains the SHA-256
  `content_hash` of `rootfs.ext4`). The `space-seed-publish` Job mounts that
  directory read-only.

## `--config=kind-test-hooks` and `bazel/rust.bzl`

Some Kind smoke scenarios (such as
`local.firewall_rules_rollout_proves_and_adopts`, which exercises
`SPACE_NODECTL_TEST_FIREWALL_RULES_WITHHOLD_REPORT`, as well as test-only
sweeper timing and token-path overrides) require workspace `test-hooks`
features that must never be compiled into production or default `--config=release`
binaries.

### How `--config=kind-test-hooks` works

1. [`bazel/core/BUILD.bazel`](../core/BUILD.bazel) defines a
   `bool_flag(name = "kind_test_hooks", build_setting_default = False)` and a
   matching `config_setting(name = "kind_test_hooks_enabled")`.
2. [`.bazelrc`](../../.bazelrc) defines `build:kind-test-hooks` and
   `test:kind-test-hooks`, which inherit `--config=kind` and set
   `--//bazel/core:release_features=false` and `--//bazel/core:kind_test_hooks=true`.
3. [`bazel/rust.bzl`](../rust.bzl) wires
   `select({"//bazel/core:kind_test_hooks_enabled": ...})` into `space_rust_library`
   and `space_rust_binary` via `_with_kind_test_hooks` using
   `_KIND_TEST_HOOKS_EXTRA_FEATURES` and `_KIND_TEST_HOOKS_EXTRA_DEPS` (for
   example, `crates/l10_foundation/test/hooks`,
   `crates/l40_api/credmgr/server`, `crates/l40_api/node/ctl/server` with
   `@crates//:libc`, and `crates/l50_app/node/ctl/svc`). Keeping this wiring in
   `bazel/rust.bzl` avoids `# keep` directives in Gazelle-managed
   `crates/*/BUILD.bazel` files.
   Cargo's Kind build enables the feature on every workspace member that
   defines it; Bazel enables it only on listed targets, so
   `//bazel:kind_test_hooks_wiring_test` fails when a crate checks
   `cfg(feature = "test-hooks")` without an entry.
4. [`docker/BUILD.bazel`](../../docker/BUILD.bazel) and
   [`bazel/systemtest/BUILD.bazel`](./BUILD.bazel) select on
   `//bazel:kind_test_hooks_enabled` so OCI image labels
   (`space.pplx.net/kind-rust-build`), `kind_service_images.manifest.json`
   (whose `rust_build` the plugin passes on as `SPACE_KIND_RUST_BUILD`), and the
   Kubernetes shards' `SPACE_SMOKE_TIERS` switch cleanly between `release` and
   `test-hooks`.

### `lib_test_hooks`, crate diamonds, and `manual`

Unit and integration tests (`space_rust_test`) often need `test-hooks` enabled
even under a normal `bazel test` invocation where `--//bazel:kind_test_hooks`
is `false`. To support that without enabling `test-hooks` on default `:lib`
targets:

- For every package listed in `_TEST_HOOKS_LIBRARY_PACKAGES` in
  [`bazel/rust.bzl`](../rust.bzl), `space_rust_library(name = "lib", ...)`
  emits a sibling `:lib_test_hooks` target whose dependencies are rewritten
  through `_TEST_HOOKS_DEP_REWRITES`.
- `space_rust_test` runs `_with_test_hooks_deps` on its plain-list `deps` and
  `aliases`, automatically linking `:lib_test_hooks` variants instead of `:lib`.
- **Preventing crate-diamond `E0308` errors.** Every intermediate workspace
  library that transitively depends on `//crates/l10_foundation/test/hooks:lib`
  (for example via `crates/l40_api/rpc/auth`) and is linked into downstream
  `space_rust_test` targets must be listed in **both**
  `_TEST_HOOKS_LIBRARY_PACKAGES` and `_TEST_HOOKS_DEP_REWRITES`. If an
  intermediate crate is omitted, a test ends up linking one copy of a shared
  crate built against `test/hooks:lib_test_hooks` and a second copy built
  against `test/hooks:lib`, causing `rustc` to reject identical-looking types
  with `E0308: mismatched types` ("perhaps two different versions of crate ...
  are being used").
- **Why `:lib_test_hooks` stays `manual`.** [`bazel/AGENTS.md`](../AGENTS.md)
  forbids tagging public targets `manual`, because `bazel build //...` must
  validate every public target. `:lib_test_hooks` is a private macro-generated
  helper variant that exists solely for `space_rust_test` targets that depend
  on it; keeping it `manual` prevents wildcard `bazel build //...` from
  compiling duplicate test-hook library graphs when no test requests them,
  while every owning test still builds and validates it.
- **Strict list checking.** `_with_test_hooks_deps(strict = True)` fails at
  loading time if a `_TEST_HOOKS_LIBRARY_PACKAGES` target uses a `select()` for
  `deps`, because Starlark `select()` objects are opaque inside legacy macros
  and silently skipping the rewrite would drop `test-hooks` from the generated
  variant.

## Artifact and OCI image verification

Bazel provides standalone hermetic verification targets for OCI image contents
and artifact layout (which run on RBE with no Docker daemon required). These
checks are separate `bazel test` targets rather than prerequisites that gate
Kind cluster startup; run all three directly using the verification command in
[Running locally](#running-locally) (`//bazel:main_ci_artifact_tests` includes
`//docker:worker_image_test`, while `//docker:kind_seed_publish_image_test` and
`//docker:kind_artifacts_test` are run separately).

### OCI image structure tests (`space_oci_image_test`)

[`docker/BUILD.bazel`](../../docker/BUILD.bazel) runs `space_oci_image_test`
(`bazel/oci.bzl`) directly on the `oci_image` layouts using the
`schemaVersion: "2.0.0"` structure specs:

- **[`docker/worker_image_test.yaml`](../../docker/worker_image_test.yaml)
  (`//docker:worker_image_test`).** Verifies `PATH`, OCI labels
  (`org.opencontainers.image.title=space-worker`, `description`, `revision`),
  every worker binary under `/opt/space/bin/` and `/opt/space/data/spaced/`,
  helper scripts, `ca-certificates`, `/etc/space/build-git-sha`, `btrfs` v7.3,
  `e2fsprogs` v1.47.4 (`e2fsck`, `resize2fs`, `dumpe2fs`, `tune2fs`),
  `/usr/local/bin/aws` and its target binary
  `/usr/local/aws-cli/v2/2.27.41/dist/aws`, network/storage utilities (`ip`,
  `tc`, `nft`, `containerd`, `cryptsetup`, `dmsetup`, `modprobe`, `sysctl`),
  and `/etc/passwd` + `/etc/group`.
- **[`docker/kind_seed_publish_image_test.yaml`](../../docker/kind_seed_publish_image_test.yaml)
  (`//docker:kind_seed_publish_image_test`).** Verifies the
  `/opt/space/bin/seed-publish-entry.sh` entrypoint, OCI labels,
  `manifest_execution_to_proto.py`, `/usr/local/bin/grpcurl`, both the
  `/usr/local/bin/aws` symlink and `/usr/local/aws-cli/v2/2.27.41/dist/aws`
  executable permissions, `/opt/space/proto/node/api/v1/cluster.proto`,
  `ca-certificates`, and `/etc/space/build-git-sha`.

### `rules_pkg` `strip_prefix` and symlink checks

When packaging files from an external repository (such as
`@aws_cli_linux_x86_64//:dist` in
[`bazel/worker/BUILD.bazel`](../worker/BUILD.bazel)), plain
`pkg_tar(strip_prefix = "/aws/dist")` does not strip across the external
repository prefix. That leaves files nested under an unexpected
`.../dist/external/...` path while the `pkg_tar` `symlinks` map still creates
`/usr/local/bin/aws -> /usr/local/aws-cli/v2/current/bin/aws -> ../dist/aws`,
producing a dangling symlink that only fails at runtime inside Kind.

Instead, use `pkg_files` with `strip_prefix.from_root("aws/dist")` and
`pkg_attributes(mode = "0755")`, then pass that `pkg_files` target to
`pkg_tar(srcs = [...], symlinks = {...})`. Always assert **both** the symlink
path (`/usr/local/bin/aws`) and the resolved target binary
(`/usr/local/aws-cli/v2/2.27.41/dist/aws` with `permissions: "-rwxr-xr-x"`) in
`container-structure-test` configs, because a `fileExistenceTests` entry on a
symlink path alone can pass even if the target is missing.

### `bazel/verify_kind_artifacts.py`

`//docker:kind_artifacts_test` runs
[`bazel/verify_kind_artifacts.py`](../verify_kind_artifacts.py) against
`//docker:kind_rust_artifacts_image`. It inspects the OCI directory layout
(`index.json`, manifest blob, config blob, and every layer tar) to verify:

- `os == "linux"` and `architecture` matches `--arch` (`amd64` or `arm64`).
- `org.opencontainers.image.title == "space-rust-build-kind"` and
  `space.pplx.net/kind-rust-build` matches the expected build mode (`release`
  or `test-hooks`).
- Every expected Kind binary under `/artifacts/bin/` (all 28 service/CLI/probe
  binaries) plus `/artifacts/etc/space-runtime-supervisor-compatibility` is
  present in the image layers.

## CI workflows and running locally

### CI workflows

The shard counts and the firewall scenario list live once, in
[`kind_matrix.bzl`](kind_matrix.bzl): `BUILD.bazel` generates a target per
entry. GitHub expands a job matrix before any step runs, so the workflows list
the same values literally, and `//bazel/systemtest:kind_matrix_workflows_test`
(a plain hermetic test) fails when the two drift.

Two reusable workflows run the Bazel Kind lanes on
`ubuntu-24.04-16core` runners with KVM enabled:

- **[`.github/workflows/bazel-kind-direct-ci.yml`](../../.github/workflows/bazel-kind-direct-ci.yml)
  (`Bazel Kind Direct CI`).** Runs on affected pull requests, nightly, pushes to `main`,
  and `workflow_dispatch` as a 5-shard matrix, one job per
  `bazel test --config=kind-test-hooks //bazel/systemtest:kind_direct_smoke_shard_<n>_test`.
  - **Fork-safe remote cache keys:** All PRs (including external forks) receive
    ungated read-only BuildBuddy cache access via `BB_RO_KEY: ${{
    vars.BB_RO_KEY }}`. Write access (`BB_RW_KEY: ${{ secrets.BB_RW_KEY }}`,
    gated by `environment: ci`) is enabled strictly on `push` events to
    `refs/heads/main` in `perplexityai/SPACE`.
- **[`.github/workflows/bazel-kind-matrix-ci.yml`](../../.github/workflows/bazel-kind-matrix-ci.yml)
  (`Bazel Kind Matrix CI`).** Uses read-only BuildBuddy access
  (`BB_RO_KEY`, `BB_READ_ONLY: "1"`) to pull cached RBE artifacts and runs:
  - `kind-smoke`: 14-shard Kubernetes + Firecracker smoke matrix
    (`//bazel/systemtest:kind_smoke_shard_{1..14}_test`,
    `telemetry_mode="otel"`, `storage_credentials="exchange"`) on `main` pushes
    and affected pull requests with routine and main tiers, including placement.
    Manual dispatch also runs this matrix by default. Set `release_smoke=true`
    for the routine tier without test hooks and with ThinLTO instead of the
    fast Kind profile. Images remain unstamped. Firewall tests always use hooks.
  - `kind-firewall-rules-smoke`: per-scenario firewall-rules matrix
    (`//bazel/systemtest:kind_firewall_rules_<scenario>_test`,
    `telemetry_mode="off"`) on affected pull requests (advisory, outside
    `space-pull-ci`), nightly and `workflow_dispatch`
    (`run_kind_firewall_rules` defaults to `false`, so enable
    `run_kind_firewall_rules=true` when manually dispatching the firewall
    matrix).

Both workflows build and load the two node images with
[`load-kind-nodes.sh`](load-kind-nodes.sh) before starting `:precreate`
in the background alongside `bazel test`. With `SPACE_KIND_PRECREATED_CLUSTER=1`
the plugin checks both loaded images against its tarballs without loading
them again and requires a successful `SPACE_KIND_PRECREATE_DONE_FILE`
receipt from that run before deploying. The workflow clears the old file
and atomically publishes the exit status of `:precreate`, which checks host
mounts and storage. Do not reuse a receipt or set these variables for a
local run; the plugin runs `:precreate` itself.

Pull CI evaluates the three target groups in a single Bazel diff gate.
Unlabelled drafts defer affected groups; `kind-smoke` forces the smoke and
allows other affected groups to run. Selected pull request and main jobs
are blocking except for the advisory firewall lane. Neither workflow runs in the merge queue. See
[Target-impact gating for `no-remote-exec` workflows (`bazel-diff`)](../PERF_NOTES.md#target-impact-gating-for-no-remote-exec-workflows-bazel-diff)
in `bazel/PERF_NOTES.md`.

### Running locally

1. **Install host prerequisites** (Linux x86_64 host with `/dev/kvm`, Docker,
   and raised `fs.inotify` / `fs.aio-max-nr` limits):

   ```bash
   bash infra/space/kind/scripts/install-prereqs.sh
   bash infra/space/kind/scripts/install-fc-vendor.sh
   ```

   > **Warning:** `host-udev-mask.sh` persistently masks matching host udev
   > rules in `/etc/udev/rules.d` (linking them to `/dev/null`), which prevents
   > later LVM or md RAID auto-activation on the host. Run SPACE in a dedicated
   > VM if the host uses LVM or md RAID — see the host udev and dedicated-VM
   > guidance in [`docs/installation.md`](../../docs/installation.md).

   ```bash
   sudo bash infra/space/kind/scripts/host-udev-mask.sh
   ```

2. **Run a Direct substrate smoke shard:**

   ```bash
   bazel test --config=kind-direct --test_output=streamed \
     //bazel/systemtest:kind_direct_smoke_shard_1_test
   ```

3. **Run a Kubernetes smoke shard or firewall-rules scenario:**

   ```bash
   # Release binaries (default Kind config)
   bazel test --config=kind --test_output=streamed \
     //bazel/systemtest:kind_smoke_shard_1_test

   # With workspace test-hooks enabled (required for rollout_proves_and_adopts)
   bazel test --config=kind-test-hooks --test_output=streamed \
     //bazel/systemtest:kind_firewall_rules_rollout_proves_and_adopts_test
   ```

4. **Verify OCI images and artifact layout without starting Kind:**

   ```bash
   bazel test \
     //docker:worker_image_test \
     //docker:kind_seed_publish_image_test \
     //docker:kind_artifacts_test
   ```

5. **Debugging flags:**
   - `--test_env=SPACE_SYSTEMTEST_DRY_RUN=1` (for example,
     `bazel test --config=kind-direct --test_env=SPACE_SYSTEMTEST_DRY_RUN=1 //bazel/systemtest:kind_direct_smoke_shard_1_test`):
     verifies fixture wiring and environment injection without running the
     Kind cluster setup or smoke suite. Pass it via `--test_env` because
     `SPACE_SYSTEMTEST_DRY_RUN` is not in `env_inherit`.
   - `SPACE_KIND_SKIP_TEARDOWN=1`: leaves the Kind cluster running after the
     test exits so you can inspect pods and logs with `kubectl --context
     kind-space-local`. Tear it down afterward with
     `bash infra/space/kind/scripts/teardown.sh`. Add `--nocache_test_results`:
     a cached pass starts no cluster, so there is nothing to leave running.

## Troubleshooting and common pitfalls

- **Crate-diamond `E0308` errors in `space_rust_test`.** If a Rust test fails
  with `E0308: mismatched types` naming the same workspace type twice after
  adding a new dependency that transitively reaches `test-hooks`, add the
  intermediate library package to both `_TEST_HOOKS_LIBRARY_PACKAGES` and
  `_TEST_HOOKS_DEP_REWRITES` in [`bazel/rust.bzl`](../rust.bzl).
- **Dangling OCI symlinks from external repos.** If a binary works in Docker
  builds but returns `No such file or directory` inside a Bazel-built OCI
  container, inspect the layer tarball (`tar -tvf`) for an extra `external/`
  prefix and switch from `pkg_tar(strip_prefix = ...)` to `pkg_files` with
  `strip_prefix.from_root(...)`. Add both the symlink and target binary to the
  image's `container-structure-test` YAML.
- **Kind image loading or pre-existing cluster refusal.** `kind_plugin` refuses
  to adopt an already-running local `space-local` cluster. If a previous run exited with
  `SPACE_KIND_SKIP_TEARDOWN=1`, run `bash infra/space/kind/scripts/teardown.sh`
  before starting a fresh `bazel test`. If `kind-load-image.py` cannot read an
  image's config digest or loads onto the wrong nodes, check
  `~/.space-devbox/kind/plugin-provision-*.log` and `tilt-*.log` for
  `SPACE_KIND_PREBUILT_TARBALLS_MANIFEST` and `SPACE_KIND_IMAGE_PLACEMENT`.
- **Cache determinism and remote cache bloat.** Never remove
  `--modify_execution_info=^OCITarball$=+no-remote-cache` or enable `--stamp`
  on non-release targets ([`bazel/AGENTS.md`](../AGENTS.md)): stamping volatile
  git metadata outside `--config=release` busts remote cache hits across
  branches, and uploading uncompressed `oci_tarball` outputs saturates remote
  CAS bandwidth.
