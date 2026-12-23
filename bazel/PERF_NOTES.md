# Bazel Performance Notes & Rejected Experiments

Internal engineering notes capturing measured Bazel build, OCI verification,
and RBE performance characteristics in SPACE, along with experiments we
evaluated and intentionally rejected so future work does not re-run dead ends.

For Bazel-native Kind fixture wiring and test execution, see
[`bazel/systemtest/README.md`](./systemtest/README.md).

## `//docker:worker_image` size & `container_structure_test` scaling

### Byte breakdown (`--config=ci` fastbuild)

The measured `--config=ci` fastbuild `:worker_image_tarball` is **~2.41 GiB**:

| Component | Size | Share |
| --- | --- | --- |
| 22 fastbuild Rust binaries (`worker_bins_layer.tar`: 1.79 GiB + `worker_guest_bins_layer.tar`: 134.8 MiB) | ~1.92 GiB | ~80% |
| `//bazel/worker:worker_runtime_base` (240.5 MiB apt + 227.9 MiB AWS CLI + 28.4 MiB Ubuntu 24.04 + 5.5 MiB `e2fsprogs`/`btrfs-progs`) | ~502 MiB | ~20% |

### `container_structure_test(driver = "tar")` linear re-scan

`container_structure_test` with `driver = "tar"` re-scans the entire ~2.41 GiB
tarball linearly once per `fileExistenceTest` entry:

| `fileExistenceTests` count | Measured wall time |
| --- | --- |
| 1 test | 5.17 s (local) |
| 5 tests | 26.0 s (local) |
| 52 tests | 269.8 s (local) / 404–446 s (default RBE) |

### What works

- **Strip debug info on fastbuild Rust binaries (`-Cstrip=debuginfo`).**
  Directly shrinks the ~1.92 GiB (~80%) fastbuild binary layers.
- **Split static base checks into a separate `worker_runtime_base_test`
  (in-flight in PR #3147, not yet on `main`).** Verifying
  `//bazel/worker:worker_runtime_base` independently keeps base-layer
  assertions cached across Rust edits and cuts the number of `fileExistenceTests`
  re-scanning the full `:worker_image_tarball`.
- **Prune unused base-layer files.** Removing doc/man/locale trees and AWS CLI
  examples drops 7,502 files from the base image.
- **Right-size `worker_image_test` resources.** Setting `test.EstimatedCPU` and
  `test.EstimatedMemory` keeps the tarball resident in the RBE worker's page
  cache across test passes.

### Rejected OCI & prebuild experiments

- **Gzipping fastbuild Rust binary layers.** Compressing `worker_bins_layer.tar`
  shrinks the tarball on disk (~1.79 GiB -> ~470 MiB), but
  `container_structure_test(driver = "tar")` re-decompresses every gzipped
  layer on every `fileExistenceTest` (32–52x). That regresses both CPU and
  wall-clock time and adds gzip compression overhead to every fastbuild
  rebuild.
- **Passing the OCI layout directory directly to `container_structure_test --driver tar`.**
  `--driver tar` rejects an OCI layout directory and falls back to attempting a
  remote registry pull; passing the `:worker_image_tarball` Docker-save tar is
  required.
- **Prebuilding `worker_runtime_base`, third-party Rust crates, or C/C++ system
  tools (`e2fsprogs` / `btrfs-progs`) to GHCR.** Warm PRs already achieve
  ~98–99% BuildBuddy RBE cache hits:
  - `Cargo.lock` churns almost daily, so prebuilt third-party crate images
    would go stale continuously.
  - C/C++ system tools (`e2fsprogs`, `btrfs-progs`, `util-linux`) rarely change
    and stay hot in RBE CAS.
  - `worker_runtime_base` is only ~20% of `worker_image`.
  Prebuilding adds registry maintenance and digest-bump choreography for ~0 s
  normal-PR gain.

## RBE concurrency, Rust compilation & test graph findings

- **`--jobs=200` vs. per-action `EstimatedCPU` / `EstimatedMemory`.** Warm PRs
  execute 24–288 remote actions, so increasing `--jobs` does not improve
  critical-path latency. Sizing individual heavy actions (`EstimatedCPU` /
  `EstimatedMemory`) helps heavy Rust compiles and `worker_image_test` instead.
- **Pipelined Rust compilation (`pipelined_compilation=True`).** Works globally
  for Linux targets, but must be disabled inside `_configure_windows_guest`
  ([`bazel/windows_guest.bzl`](./windows_guest.bzl)) because Windows MSVC
  cross-compilation hits `E0463` under `experimental_use_cc_common_link`.
- **Rejected: parallel rustc front end with pipelining.** We tried
  `RUSTC_BOOTSTRAP=<crate>`, `-Zthreads=4` and `-Zallow-features=` on
  `api`, `sbx/mgr/server` and `cluster/controller/server` (including tests and
  test hooks). In fastbuild ([baseline](https://app.buildbuddy.io/invocation/977b160f-8a09-4d14-bc9a-697a6b70e57f)
  vs. [trial](https://app.buildbuddy.io/invocation/90e88cbd-4674-4117-94aa-dcb05abec86f)),
  API metadata, library and unit-test compiles fell from 55.6/71.3/98.8 s to
  46.7/57.1/81.8 s but used roughly 35–70% more CPU-seconds. In Kind opt
  ([baseline](https://app.buildbuddy.io/invocation/d645c9ef-f382-4638-aab3-35a7c1f40b78)
  vs. [trial](https://app.buildbuddy.io/invocation/a277c1a1-3966-43ca-a2e6-894e7179536d)),
  library compiles in the order above rose from 84.7/101.5/44.7 s to
  104.7/131.9/59.1 s. These are individual RBE executions, not end-to-end
  comparisons. With pipelined metadata, both trials failed downstream with
  `E0463` for `pplx_space_cluster_controller_server` (Clippy in fastbuild,
  rustc in Kind). Keep the default front end.
- **`sbx/mgr/server:unit_test` must stay `no-remote-exec`.** Standard UID-0 RBE
  containers trigger `root_or_skip` and `volmgr` retry loops; keep
  `no-remote-exec` on this target rather than trying to run it on default RBE.
  It runs on the CI runner in four shards. `rust.bzl` shards it through
  `service_test_wrapper.sh`, not rules_rust's `experimental_enable_sharding`,
  whose `--exact` would stop `--skip` prefixes from excluding privileged tests.
- **Do not split `cluster/controller/server` -> `api:lib`.** The dependency
  spans 13 imported modules and 100+ files (`SandboxController` alone covers
  73 files). Once `pipelined_compilation=True` is enabled, the refactoring
  complexity does not justify the marginal critical-path gain.
- **`exclusive-if-local` vs. `exclusive`.** Prefer `exclusive-if-local` over
  `exclusive`: it preserves local test serialization but allows parallel
  execution on RBE with the [pinned Bazel](../.bazelversion) 9.4.0
  ([bazelbuild/bazel#32921](https://github.com/bazelbuild/bazel/pull/32921)).
  Bazel 9.2.0 serialized these tests even on RBE.
- **GitHub Actions `--repo_contents_cache` key & cache hygiene.** Keying
  `bazel-repo-contents-cache` by `${{ github.job }}` (see
  [`.github/actions/setup-buildbuddy/action.yml`](../.github/actions/setup-buildbuddy/action.yml))
  duplicates >11 GB across jobs and exceeds GitHub Actions' 10 GB cache
  eviction cap. Share a single cache key across jobs (`bazel-repo-contents-v2-*`),
  save only on `main` pushes in the primary job, and **omit `restore-keys` on
  the saving step**: Bazel's `--repo_contents_cache` GC defaults
  (`--repo_contents_cache_gc_idle_delay=5m`, `--repo_contents_cache_gc_max_age=14d`)
  never trigger on ephemeral CI runners, so restoring an older lockfile's cache
  into a saving job caused monotonic growth across `MODULE.bazel.lock` bumps
  (3.84 GiB -> 4.02 GiB -> 4.08 GiB, taking ~42.6 s to restore per job). Keep
  `restore-keys` only on read-only `actions/cache/restore` jobs.
- **BCR registry files require `--repository_cache`, not `--repo_contents_cache`.**
  Bazel 9's `--repo_contents_cache` caches reproducible repository rule outputs,
  not Bzlmod registry files (`MODULE.bazel`, `source.json`,
  `bazel_registry.json`). Without `--repository_cache`, every CI job re-fetched
  463 BCR files (~3.5–4 s wall / 138 s cumulative). `setup-buildbuddy` now
  restores a tiny BCR-only `--repository_cache` (`bazel-bcr-cache-v1-*`, ~275 KB
  compressed, 464 entries from `MODULE.bazel.lock`) populated by
  [`.github/actions/setup-buildbuddy/populate_bcr_cache.py`](../.github/actions/setup-buildbuddy/populate_bcr_cache.py)
  and saved **before** any `bazel` command runs so large downloaded source
  tarballs never enter the saved cache.
- **`rules_distroless` `deb_import` & `deb_filemap` reproducibility.** Upstream
  `rules_distroless@0.9.4` (latest on BCR) does not return
  `rctx.repo_metadata(reproducible = True)` in `apt/private/deb_import.bzl`,
  causing Bazel 9 to skip `--repo_contents_cache` for all 98+
  `rules_distroless++apt+*` `.deb` repos (~8 s wall / 73 s cumulative per job).
  Pinning `rules_distroless` to official release `v0.11.2` via
  `archive_override` in [`MODULE.bazel`](../MODULE.bazel) picks up
  `bazel-contrib/rules_distroless#279` for `deb_import`, and patching
  [`bazel/patches/rules-distroless-deb-filemap-reproducible.patch`](./patches/rules-distroless-deb-filemap-reproducible.patch)
  adds the same `repo_metadata(reproducible = True)` return to `v0.11.2`'s
  `apt/private/deb_filemap.bzl`, dropping `rules_distroless++apt+*` cache
  misses to 0.
- **Why `--experimental_remote_repo_contents_cache` was deferred on Bazel 9.2.0.**
  The original evaluation found a gRPC
  ByteStream timeout hang (`bazelbuild/bazel#30780`, fixed in 9.3.2),
  incompatibility with `bazel-diff` external-repo hashing
  (`Tinder/bazel-diff#506` / `bazelbuild/bazel#31244`), and a path-containment
  bug fixed in 9.3.0+.

## Target-impact gating for `no-remote-exec` workflows (`bazel-diff`)

### Head-to-head benchmark (`bazel-diff` v83.0.0 vs. `target-determinator` v0.34.1)

Evaluated on SPACE `main` (`ae8fd88`) on a 4 vCPU / 7.8 GiB RAM Linux runner
(the same runner class used by GitHub Actions `ubuntu-24.04` pre-flight jobs):

| Tool & mode | Measured result on SPACE `main` (`ae8fd88`, 4 vCPU / 7.8 GiB RAM) | Verdict |
| --- | --- | --- |
| `Tinder/bazel-diff` v83.0.0 (`bazel-diff-rust-linux-amd64`, `--partialGraph` + `--baseHashes` + `--seed-filepaths`) | **~0.5 s** incremental head hash + impacted-target diff on source-only PRs (no `bazel query` invocation when cached `base_pg.json` hits) | **Adopted** for the 3 PR-triggered `no-remote-exec` CI workflows |
| `bazel-contrib/target-determinator` v0.34.1 | **OOMs** on 4 vCPU / 7.8 GiB RAM while analyzing 746,894 configured targets and fetching ~12 GiB of external repositories | **Rejected** — requires full configured-graph analysis and exceeds 4-core runner memory |

### How the `--partialGraph` + `--seed-filepaths` gate works

1. **Base hash publication (`push` to `main`).** The `bazel-diff-base-hashes`
   job in [`.github/workflows/bazel-ci.yml`](../.github/workflows/bazel-ci.yml)
   runs `bazel-diff-rust-linux-amd64` v83.0.0 (SHA-256 verified) with
   `--partialGraph` and `-s .github/actions/bazel-diff-gate/seed-filepaths.txt`
   (`.bazelrc`, `tools/buildbuddy.bazelrc`, `.bazelversion`, `MODULE.bazel`,
   `MODULE.bazel.lock`) and saves `base_pg.json` to `actions/cache` under
   `bazel-diff-v83-${{ github.sha }}`.
2. **Pre-flight `diff-gate` job (`ubuntu-24.04`, ~15–30 s when the head
   hashes derive without Bazel).** Pull CI invokes
   [`.github/actions/bazel-diff-gate/action.yml`](../.github/actions/bazel-diff-gate/action.yml)
   once, with separate decisions for each group. It selects whole lanes or
   passes skip flags to reusable workflows before provisioning heavy runners:
   - [Pull CI](../.github/workflows/pull-ci.yml): separate Kind groups for
     `//bazel/systemtest:kind_direct_smoke_shard_*_test`, `kind_smoke_shard_*_test`
     and `kind_firewall_rules_*_test`. The `kind-smoke` label forces smoke
     and lifts draft deferral for affected lanes.
   - [`.github/workflows/bazel-guest-kernel-ci.yml`](../.github/workflows/bazel-guest-kernel-ci.yml):
     `//bazel/guest_kernel:guest_kernel_smoke_x86_64_test`,
     `//bazel/guest_kernel:guest_kernel_smoke_aarch64_test`,
     `//scripts/tests:test_firecracker_kernel_build`, and
     `//ci/scripts:test_guest_kernel_ci`
   - [`.github/workflows/bazel-host-tests-ci.yml`](../.github/workflows/bazel-host-tests-ci.yml):
     `//bazel:privileged_btrfs_rust_tests` + `//bazel:run_privileged_test` +
     `//ci/scripts:with-nocow-test-filesystem.sh` + `//scripts:lib/space-smoke-prereqs.sh`
     (`run_btrfs`), plus separate ext4, host tool and fuzz groups
   - [`.github/workflows/bazel-gateway-traffic-ci.yml`](../.github/workflows/bazel-gateway-traffic-ci.yml):
     `//bazel:gateway_traffic_bins` + `//bazel:gateway_traffic_test` +
     `//bazel/gateway:*_test`
   - [Main artifacts](../.github/workflows/bazel-main-artifacts-ci.yml):
     separate bundle verification and image execution probe groups.
3. **Why RBE-cached lanes are intentionally NOT gated.** Standard Bazel lanes
   (`bazel-ci.yml` `bazel test --config=ci //...` and `lint`) already rely on
   BuildBuddy RBE action and test caching (~98–99% cache hit rate on warm PRs)
   and execute in parallel on remote workers. Adding a pre-flight `bazel-diff`
   gate to RBE-cached lanes saves negligible wall time while introducing an
   extra serial step before remote execution starts. Only `no-remote-exec`
   host/KVM/Kind lanes — which must boot local clusters, kernels, or btrfs
   fixtures on dedicated runners even when nothing in their transitive graph
   changed — benefit materially from pre-flight target-impact gating.

### Fail-open invariants

The gate is strictly fail-open so a tooling or cache issue can never silently
skip a required test:

- **Non-PR events always run.** `push`, `merge_group`, `schedule`, and
  `workflow_dispatch` emit `should_run=true` immediately without downloading or
  invoking `bazel-diff`.
- **CI configuration is a target, not a path list.** `//:bazel_ci_config`
  holds the Pull and Main CI callers, `.github/workflows/bazel-*.yml`, `.github/actions/bazel-diff-gate/**`,
  `.github/actions/setup-buildbuddy/**`, `tools/ci/bazel.sh`, and
  `bazel/workspace_status.sh`. `run-gate.sh` adds that target to every group,
  so a change to how the lanes run opens all of them through the same target
  diff as a source change. The gate reads no `git diff` output and keeps no
  changed-path list; `precheck.sh` only picks the base commit.
- **Global Bazel configuration is seeded.** `.bazelrc`,
  `tools/buildbuddy.bazelrc`, `.bazelversion`, `MODULE.bazel`, and
  `MODULE.bazel.lock` are `--seed-filepaths` entries, so they hash into every
  target and a change to one opens every group.
- **Module-level files are followed by `bazel-diff`.** A patch, a repository
  `build_file`, `Cargo.lock`, or an included `*.MODULE.bazel` segment forces a
  full generation and impacts the targets that depend on the repositories it
  defines. An edit that leaves the resolved repositories unchanged (a comment
  in `Cargo.lock`) impacts only the targets that name the file.
- **Scripts a workflow runs around `bazel test` are named in its groups.**
  `pull-ci.yml` lists `//ci/scripts:with-nocow-test-filesystem.sh`
  and `//ci/scripts:ensure-uv.sh` next to the tests they wrap.
- **Cache-miss worktree fallback.** If `bazel-diff-v83-${BASE_SHA}` is not yet
  cached, the gate computes `BASE_SHA` hashes in a temporary detached git
  worktree (seeded by any fallback `bazel-diff-v83-` cache entry if present).
  After a successful evaluation it saves those hashes under the same exact key,
  in the pull request's own cache scope, so later runs of that pull request hit.
  This is the normal path for a stacked pull request, whose base is its parent
  branch and never a published `main` commit.
- **Fail open on any error.** Shallow git history, missing base commit,
  download/checksum failure, Bazel setup failure, or any non-zero `bazel-diff`
  exit emits `should_run=true` (and `"true"` for every group) with a workflow
  warning.

### What the gate costs and what opens it

Measured by driving `run-gate.sh` through one-file commits on an `ubuntu-24.04`
runner (4 vCPU), with base hashes generated once in the same job:

| Change | Path taken | Evaluation | Groups opened |
| --- | --- | --- | --- |
| Content edit to a source file (`Tiltfile`, a Kind script, a Rust source, a Bazel workflow) | derived, no Bazel | 0.3 s | Only the groups whose targets depend on the file; all groups for a `//:bazel_ci_config` file |
| File added, deleted, or renamed | full generation | 5.6–8.0 s | Same as above |
| Seed file (`.bazelrc`, `tools/buildbuddy.bazelrc`, `MODULE.bazel`, `MODULE.bazel.lock`) | full generation | 7.2–7.7 s | All |
| `bazel/patches/*.patch`, `bazel/worker/*.BUILD.bazel` | full generation | 5.6–7.6 s | Groups that depend on the patched repository |
| `Cargo.lock` version bump | full generation | 11.0 s | All |
| `crate.annotation` added in `bazel/crates.MODULE.bazel` | full generation | 10.9 s | Groups that depend on the crate |
| A workspace member's `Cargo.toml` (also `.cargo/config.toml`, `pnpm-workspace.yaml`) | full generation, forced | 9.7–10.6 s | Groups that depend on a crate whose resolved features changed; none for a comment |
| `README.md`, a legacy workflow, a docs page | derived or full | 0.3–7.9 s | None |

A workspace member's `Cargo.toml` is not a target and no module file names it,
so a derivation would not see it: enabling one `h2` feature in one member changed
1,091 targets while the derived path reported none. `run-gate.sh` therefore
passes those files as `--partialGraphRebuildPattern`.

Full-generation times above reuse a running Bazel server. The first full
generation on a fresh runner took 63.7 s, 74.8 s, and 76.1 s in three runs, which
is what a pull request pays in the gate job when it needs one.

Almost all of that first generation is Bazel on an empty output base, not
hashing. In pull request gate jobs with an exact base-hash hit, `run-gate.sh`
took 37–55 s (median 44 s over 5 jobs), of which hashing and the
impacted-target diff were under 2 s; passing the repository cache flags to
`bazel mod` in `tools/ci/bazel.sh` brought the same step to 30–44 s (median
36 s over 8 jobs). The largest single command is
`bazel mod graph`, which evaluates every module extension and so fetches the
repositories those extensions read, chiefly the rules_rust host toolchain
(820 MB extracted) and the Go SDK (269 MB), before `bazel query` runs.

`shim/**` opens the Kind groups through `//shim:containerd-shim-space-v2`, which
the Kind plugin hands to bring-up instead of letting it compile the shim on the
host.
