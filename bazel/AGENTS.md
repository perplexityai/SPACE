# Bazel — Agent Instructions

Repository-wide contracts for Bazel rules, `BUILD.bazel` files, `MODULE.bazel`,
and Bazel CI workflows in SPACE.

## Dependencies and ecosystem reuse

- **Prefer native Bazel rulesets over wrapper scripts**: Use typed upstream
  rules (`rules_rs` / `rules_rust`, `rules_oci`, `rules_pkg`, `rules_python`,
  `rules_nodejs`, `aspect_rules_js`, `aspect_rules_ts`, `rules_shell`,
  `rules_itest`, `rules_systemtest`, `container_structure_test`, `bazel_skylib`,
  `bazel_lib`) rather than shelling out to `cargo`, `docker`, `npm`, or manual
  binary wrapper scripts.
- **Check BCR first**: Before adding `http_archive` or `http_file`, check the
  Bazel Central Registry (BCR) for a `bazel_dep`. Prefer upstream modules and
  minimal patches over forks or vendored copies, and use `http_file` for single
  files.
- **Pin every external artifact**: Pin every `http_archive`, `http_file`,
  `oci.pull`, `rules_nodejs` toolchain, `pnpm-lock.yaml`,
  `requirements_test.txt`, and `Cargo.lock` / `rules_rs` crate lock by exact
  version plus `sha256`, `integrity`, or image digest — never mutable tags or
  branches.

## Rules, macros, and shell

- **Bazel-native actions over bash**: Prefer typed rules (`sh_test`,
  `sh_binary`, `py_test`, `rust_test`, `run_binary`, `copy_file`, `write_file`,
  `expand_template`, `diff_test`, `pkg_tar`) over `genrule` or large shell
  wrappers.
- **No inline bash in Starlark**: Put executable shell logic in checked-in `.sh`
  files (passing `bash -n` and `shellcheck`) wired through `sh_test` /
  `sh_binary` with `args` or `env` — never synthesize scripts via
  `ctx.actions.write` in `.bzl` files.
- **Standard runfiles resolution**: Resolve runtime paths with
  `@rules_shell//shell/runfiles` (`runfiles.bash` v3 boilerplate, `rlocation`,
  and `$(rlocationpath ...)` / `$(rlocationpaths ...)`) so targets work under
  `--nobuild_runfile_links` and remote execution. Leave Bazel-managed test
  variables (`TEST_TMPDIR`, `TEST_UNDECLARED_OUTPUTS_DIR`, `RUNFILES_DIR`) out
  of `env` and `env_inherit`.
- **Reuse existing abstractions**: Reuse macros in `bazel/*.bzl`, existing
  `config_setting`s, and `//platforms:*` instead of adding single-call-site
  wrappers.

## Hermeticity, caching, and cross-compilation

- **Hermetic and Linux RBE-first**: Default to reproducible actions that
  cross-compile on BuildBuddy Linux RBE rather than relying on macOS or host-OS
  workarounds. Locally, `--config=ci` applies only `--nobuild_runfile_links` and
  CI test tag filters; `tools/ci/bazel.sh` adds `--config=bb-workflow` for RBE
  and remote caching.
- **No host leakage**: Never depend on host tools (`PATH`, `/usr/...`,
  `/opt/...`, `$HOME`), `use_default_shell_env = True`, `env_inherit`, or unset
  `--action_env` flags. Never write outside declared outputs or into the source
  tree or host caches (`CARGO_HOME`, `GOCACHE`, etc.).
- **Cache-deterministic actions**: Avoid embedded timestamps, hostnames,
  absolute paths, unordered iteration, volatile inputs (`.git/`, over-broad
  `glob(["**"])`), and unnecessary configuration transitions (`transition`,
  `cfg`, `--platforms` splits). Never pass `--stamp` into non-release build or
  test targets; reserve `--config=release` (`--stamp` +
  `bazel/workspace_status.sh`) for deployable release builds, and add
  `--config=release-opt` (opt, ThinLTO, stripped symbols) when building the
  artifacts that ship.
- **Do not mask hermeticity bugs with escape tags**: Avoid `local`,
  `no-sandbox`, `no-remote`, `no-remote-exec`, `no-cache`, and
  `requires-network`. Opt out only when a host boundary is unavoidable (host
  Docker, KVM, btrfs, or live external advisory feeds), document why in a
  comment, and isolate those targets with semantic tags (`external`,
  `privileged-btrfs`, `kind-direct`, `kind-smoke`, `kind-firewall-rules`, etc.)
  filtered by `--test_tag_filters`.
- **Maximize cross-compilation**: Pin archives for all published target
  platforms in `MODULE.bazel` and wire them through `config_setting` +
  `select()` on `@platforms//os:*` and `@platforms//cpu:*` instead of adding
  single-OS or single-CPU `target_compatible_with` locks.

## Target hygiene, OCI images, and language rules

- **No `manual` on public targets**: Keep every public target buildable via
  `bazel build //...`. Restrict `manual` to private macro-generated helper
  targets wrapped by a public target or compiled only under a dedicated config
  (such as internal `lib_test_hooks` variants).
- **Rust macros and test-hooks graph**: Use `bazel/rust.bzl` macros
  (`space_rust_library`, `space_rust_binary`, `space_rust_test`) so lint config
  and `rust_error_policy_test` stay attached. When adding `--config=kind-test-hooks`
  crate variants (`_TEST_HOOKS_LIBRARY_PACKAGES` / `_TEST_HOOKS_DEP_REWRITES` in
  `bazel/rust.bzl`), rewrite every intermediate library crate that re-exports or
  shares types from a test-hooks crate to prevent crate-diamond `E0308` type
  mismatches.
- **JS/TS and pnpm**: Use `rules_nodejs`, `aspect_rules_js`, `aspect_rules_ts`,
  root `pnpm-workspace.yaml` / `pnpm-lock.yaml`, and `gazelle_ts` instead of
  manual Node downloads or raw `npm` scripts. Always wire `_typecheck` outputs
  into `space_ts_library` and `space_ts_test` (`bazel/ts.bzl`) so `bazel test`
  enforces TypeScript typechecking.
- **OCI layers and structure tests**: Build image layers with `rules_pkg`
  (`pkg_tar`, `pkg_mkdirs`) and `rules_oci` (`oci_image`, `oci_load`), and cover
  every published image with `space_oci_image_test` (`bazel/oci.bzl`) for direct
  OCI layout verification against `schemaVersion: "2.0.0"` specs (use
  `container_structure_test` only if a spec requires `commandTests` or other
  runtime checks). Verify both symlinks and their target binaries/paths — and
  check `strip_prefix` in `pkg_tar` / `pkg_files` — so layered binaries such as
  `/usr/local/bin/aws` never dangle.
- **License notices**: A layer with a binary built from third-party source also
  packages the upstream license files of that source and of the libraries
  linked into it, under `/usr/share/licenses/<package>/` with their upstream
  relative paths (`e2fsprogs_licenses` in `bazel/worker/BUILD.bazel`). Layers
  built from apt packages keep `/usr/share/doc/<package>/copyright`
  and `NOTICE*`
  (`bazel/usrmerge/usrmerge_lib.py`).

## CI workflows, BuildBuddy auth, and local hooks

- **Independent CI workflows**: Keep independent Bazel CI lanes in separate
  top-level `.github/workflows/bazel-*.yml` workflows rather than chaining
  unrelated jobs into one workflow.
- **BuildBuddy keys**: Give every Bazel job the read-only `secrets.BB_RBE_KEY`,
  which allows RBE and cache reads (with `BB_READ_ONLY: "1"` on read-only
  lanes). Reusable workflows declare it with `required: false`, and every
  caller forwards it. Never put a BuildBuddy key in a repository variable:
  those are public. Bind `environment: ci` and `secrets.BB_RW_KEY` only on
  `push` to `refs/heads/main` in `perplexityai/SPACE`; pull requests and the
  merge queue never receive the writer key.
- **Fork pull requests**: GitHub withholds both secrets from forks, so
  `tools/ci/bazel.sh` warns and runs Bazel on the runner without RBE or the
  remote cache. `bazel-ci.yml` then runs the `privileged-rbe` tests in a
  second pass, as root through `//bazel:run_privileged_test`
  (`--config=ci-no-rbe-privileged`), so no test is dropped.
- **Buildifier**: Keep all `MODULE.bazel`, `BUILD.bazel`, and `.bzl` files
  clean under `buildifier -mode=check -lint=warn`.
- **Gazelle**: Let Gazelle (`//bazel/gazelle:gazelle`, configured for Go,
  Python, Rust, and TypeScript) own generated `BUILD.bazel` files. Avoid
  `# keep` or broad `# gazelle:ignore` directives without a documented reason,
  and keep targets alongside their sources.
- **Workspace version**: `WORKSPACE_VERSION` in `bazel/core/version.bzl` is
  the only hand-edited copy. Bump it with
  `bazel run //bazel/version:sync_workspace_version -- --set X.Y.Z`, which
  regenerates `Cargo.toml`, `MODULE.bazel`, `Cargo.lock` and `fuzz/Cargo.lock`;
  never edit those version fields by hand. Never set `version` or
  `CARGO_PKG_VERSION` in a `BUILD.bazel` file; the Rust macros and
  `guest_update_catalog_dir` default to `WORKSPACE_VERSION`. Load
  `//bazel/core:version.bzl` when a new rule needs the version.
- **Local git hooks (`lefthook.yaml`)**: Install hooks with `lefthook install`.
  `pre-commit` auto-fixes `buildifier` and `rustfmt` (`stage_fixed: true`) and
  checks shell syntax (`bash -n`), while `pre-push` only checks: Gazelle and
  Buildifier drift, `repo_structure_test`, archcheck, migration guards, and
  Rust/Go static checks, all with Bazel's pinned toolchains. Do not call a host
  `cargo`, `go` or `rustfmt` from a hook. `Bazel lint` enforces
  zero drift in CI (`lefthook validate` and
  `lefthook run pre-commit --all-files --command buildifier --command shell-syntax`).
- **Infrastructure checks**: Terraform, Packer, Helm and ShellCheck static
  checks for `infra/space/aws` and `infra/space/packer` are `iac_test`
  targets (`//bazel/iac:iac_test.bzl`). They run `//bazel/iac:static_check.sh`
  on declared sources staged by runfiles key, with tools pinned by checksum in
  `MODULE.bazel` (`//bazel/iac:terraform`, `:packer`, `:shellcheck`) or the
  `rules_helm` toolchain (`//bazel/system_tools:helm`). Do not fall back to a
  tool on the host `PATH`; bump the pin instead.
  The networked checks (`terraform init`/`validate` and `terraform test`, with
  `-lockfile=readonly`, and `packer init`/`validate` with the amazon plugin
  pinned in `MODULE.bazel`) are tagged `functional_test` and `external`, so
  `test:ci` skips them. `oss-registry.yml` and `reference-deployment.yml` run
  them with `--test_tag_filters=`.
- **Where a check belongs**: A check that compares against a base commit or
  diff (archcheck's baseline comparison, the migration guards) is a
  `lefthook.yaml` `pre-push` command; CI runs it with
  `lefthook run pre-push --all-files --command <name>` (`bazel-ci.yml`,
  `bazel-rust-static-ci.yml`). A hermetic check is a Bazel test. A
  non-hermetic check (network, host tools, timed runs) is a Bazel test tagged
  `functional_test`, `external` and `no-cache` (plus the escape tags it needs,
  each justified), run by its lane with `--test_tag_filters=functional_test`.
- **Adding a test**: Declare it in the `BUILD.bazel` beside its sources with the
  `bazel/*.bzl` macros (Gazelle generates Rust, Go, Python and TypeScript
  targets). `bazel-ci.yml` runs `bazel test --config=ci //...`, so a new target
  runs in Pull and Main CI unless a tag that `test:ci` in `.bazelrc` excludes
  routes it to its host lane. A new tag needs that lane. If the test cannot run
  on a plain Linux host, also exclude the tag in the default `test` filter
  there. The defaults apply to explicitly named targets as well, so a lane
  without a config must pass `--test_tag_filters=`.
- **Windows guest tests (exception)**: Bazel cross-compiles the Windows guest
  test binaries, but the `windows-guest` job in `bazel-ci.yml` runs them with
  PowerShell on a Windows runner, because there is no Windows execution
  platform. That run is a documented exception to running tests through
  `bazel test`.
- **Module upgrades**: When upgrading Bazel, rulesets, or BCR modules, drop
  patches fixed upstream and verify any remaining patches still apply cleanly.

## CI Performance and Cache-Correctness Rules

- **Opt out of monolithic `repo-cache` on lightweight/static lanes**: Do not
  attach the ~4 GB `bazel-repo-contents-cache` archive to every Bazel workflow.
  Pass `repo-cache: "false"` to `./.github/actions/setup-buildbuddy` on static,
  vetting, and RBE-only lanes where downloading and restoring the tarball on
  4-core runners costs more than fetching needed repo rules; keep `repo-cache`
  only where local builds genuinely need it, and preserve
  `BAZEL_REPO_CONTENTS_CACHE` across `sudo` whenever a job runs Bazel via
  `sudo`.
- **Opt out of global lint aspects on non-lint jobs and preserve Skyframe**:
  Because `clippy_checks` and `rustfmt_checks` are enabled via `common`
  aspects, pass `--output_groups=-clippy_checks,-rustfmt_checks` on non-lint
  jobs (with an inline note that `bazel-rust-static-ci.yml` enforces them). In
  `rust-clippy`, keep consecutive invocations on the exact same flags
  (`--config=ci --config=clippy`)—building `//crates/...` (including
  `rust_test` targets) and `//bazel:windows_guest_clippy` before running
  `bazel test --test_tag_filters=repo-structure //bazel:repo_structure_test`—so
  Skyframe's analysis cache is reused without flag-mismatch invalidations.
- **Keep compilation remote for host-only / privileged Rust tests**: Keep
  `Rustc`/`Clippy`/`Rustfmt` actions on RBE (via
  `--modify_execution_info=^(Rustc|Clippy|Rustfmt)$=-no-remote-exec` and
  local `TestRunner` execution, rather than forcing local compilation), align
  RBE cache keys with `--config=ci`, and avoid `--build_tests_only=false` when
  filtering with `--test_tag_filters`.
- **Verify OCI images directly from `oci_image` layouts**: Use
  `space_oci_image_test` (`bazel/verify_oci_image.py`) against `oci_image`
  layouts rather than assembling multi-GB `OCITarball` archives or loading
  tarballs into a Docker daemon in CI. Layer replay must match OCI spec
  semantics: a directory header replaces a lower-layer symlink, whereas child
  paths without a directory header traverse parent symlinks.
- **Hash permission/metadata dependencies on remote-cached actions**: Any
  remote-cached action whose output depends on file permissions (`chmod`) or
  host metadata must include those attributes in its action inputs (or mark
  host-probing actions local `no-cache`/`no-remote` when probing host-side
  attributes).
- **Overlap Kind/Firecracker setup with builds and calibrate shard weights**:
  For smoke matrix jobs, pre-install observability (`--observability`) during
  background cluster pre-creation so Helm/image setup overlaps with Bazel
  builds, and keep `space_smoke/sharding.py` duration hints calibrated to
  measured multi-run medians.
- **Separate `queue_wait` from `active_runtime` when benchmarking**: Always
  split GitHub Actions concurrency/runner `queue_wait` from `active_runtime` so
  queueing delays do not skew before/after CI comparisons.

## Common commands

```bash
# Main Bazel CI build + test lane, as bazel-ci.yml runs it (runs Clippy and
# rustfmt aspects by default)
bazel test --config=ci --build_tests_only=false --test_output=errors //...

# Refresh MODULE.bazel.lock after changing MODULE.bazel, Cargo.lock or another
# module extension input; CI runs every command with --lockfile_mode=error
bazel mod deps --lockfile_mode=update

# Regenerate or verify Gazelle-managed BUILD.bazel files (Go, Python, Rust, TS)
bazel run //bazel/gazelle:gazelle
bazel run //bazel/gazelle:gazelle -- -mode=diff

# Check Bazel formatting with Buildifier
bazel run @buildifier_prebuilt//:buildifier -- -mode=check -lint=warn "$PWD/MODULE.bazel" "$PWD/bazel/BUILD.bazel"

# Check Rust formatting without compiling crates or running Clippy
bazel build --config=ci --config=rustfmt --build_tag_filters=-itest-wrapper //crates/... //fuzz/... //scripts:env_contract_generator

# Run Clippy without rustfmt or linking final binaries
bazel build --config=ci --config=clippy --build_tag_filters=-itest-wrapper //crates/... //fuzz/... //scripts:env_contract_generator //bazel:isolated_feature_clippy //bazel:windows_guest_clippy

# Run repository architecture checks (archcheck)
bazel test --config=ci //bazel:repo_structure_test

# Run OCI container-structure tests
bazel test --config=ci //bazel:main_ci_artifact_tests

# Run one Bazel-native Kind direct smoke shard (requires host KVM and Docker);
# :kind_direct_smoke_test runs all five
SPACE_REPO_ROOT="$PWD" bazel test --config=kind-direct //bazel/systemtest:kind_direct_smoke_shard_1_test

# Run one Kubernetes Kind smoke shard (requires host KVM and Docker)
SPACE_REPO_ROOT="$PWD" bazel test --config=kind //bazel/systemtest:kind_smoke_shard_1_test
```

Each `bazel-*-ci.yml` workflow is the exact command for its lane, including
the host lanes (`bazel-host-tests-ci.yml`, `bazel-gateway-traffic-ci.yml`) that
need root or a dedicated runner.

## Reference docs

- [`bazel/systemtest/README.md`](./systemtest/README.md) — Bazel-native Kind
  cluster fixtures, OCI verification, `--config=kind-test-hooks`, CI lanes, and
  troubleshooting.
- [`bazel/PERF_NOTES.md`](./PERF_NOTES.md) — Measured OCI image sizes,
  `container_structure_test` scaling, RBE sizing, and rejected experiments.
