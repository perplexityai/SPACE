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
- **`sbx/mgr/server:unit_test` must stay `no-remote-exec`.** Standard UID-0 RBE
  containers trigger `root_or_skip` and `volmgr` retry loops; keep
  `no-remote-exec` on this target rather than trying to run it on default RBE.
- **Do not split `cluster/controller/server` -> `api:lib`.** The dependency
  spans 13 imported modules and 100+ files (`SandboxController` alone covers
  73 files). Once `pipelined_compilation=True` is enabled, the refactoring
  complexity does not justify the marginal critical-path gain.
- **`exclusive-if-local` vs. `exclusive`.** Prefer `exclusive-if-local` over
  `exclusive`: it preserves local test serialization and future-proofs for
  Bazel 9.4.0+ (`bazelbuild/bazel#29758`), while [`.bazelversion`](../.bazelversion)
  `9.2.0` still serializes these tests on RBE today.
- **GitHub Actions `--repo_contents_cache` key.** Keying
  `bazel-repo-contents-cache` by `${{ github.job }}` (see
  [`.github/actions/setup-buildbuddy/action.yml`](../.github/actions/setup-buildbuddy/action.yml))
  duplicates >11 GB across jobs and exceeds GitHub Actions' 10 GB cache
  eviction cap. Share a single cache key across jobs and save the cache only on
  `main` pushes in the primary job.
