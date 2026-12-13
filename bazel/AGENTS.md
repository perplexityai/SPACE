# Bazel — Agent Instructions

This file defines repository-wide contracts for Bazel rules, `BUILD.bazel` files,
`MODULE.bazel`, and Bazel CI workflows under SPACE.

## Dependencies and ecosystem reuse

- **Check BCR first**: Before adding an `http_archive` or `http_file`, check the
  Bazel Central Registry (BCR) for an existing `bazel_dep` module. Prefer
  upstream modules and minimal patches over forks or vendored copies, and use
  `http_file` rather than `http_archive` for single files.
- **Pin every external artifact**: Every `http_archive`, `http_file`, `oci_pull`,
  and prebuilt binary must be pinned by `sha256` / `integrity` or an image
  digest — never mutable tags or branches.
- **Consult upstream rulesets first**: Before writing custom Starlark rules or
  glue scripts, check BCR and upstream building blocks (`rules_rust`, `rules_rs`,
  `rules_shell`, `rules_python`, `rules_oci`, `rules_itest`, `rules_systemtest`,
  `aspect_rules_lint`, `bazel_skylib`, and `bazel_lib` helpers such as
  `run_binary`, `copy_file`, `write_file`, `expand_template`, `diff_test`, and
  `pkg_tar`).

## Rules, macros, and shell

- **Bazel-native over huge bash scripts**: Prefer typed native rules (`sh_test`,
  `sh_binary`, `py_test`, `rust_test`, `run_binary`, `rules_oci`, `rules_itest`,
  `rules_systemtest`, etc.) over `genrule` shell or large wrapper scripts. Do not
  write huge bash scripts; keep shell glue minimal and idiomatic.
- **No inline bash in Starlark**: Never synthesize shell scripts inside `.bzl`
  files via `ctx.actions.write`. Put executable logic in separate checked-in
  `.sh` scripts (passing `shellcheck`) and wire them through `sh_test` /
  `sh_binary` with `args` or `env`.
- **Standard runfiles resolution**: Always resolve runtime paths with
  `@rules_shell//shell/runfiles` (the standard `runfiles.bash` v3 boilerplate,
  `rlocation`, and `$(rlocationpath ...)` / `$(rlocationpaths ...)`) rather
  than hand-rolled `realpath` or `short_path` lookups, so targets work under
  `--nobuild_runfile_links` and remote execution. Do not pass Bazel-managed
  test variables (`TEST_TMPDIR`, `TEST_UNDECLARED_OUTPUTS_DIR`, `RUNFILES_DIR`)
  through `env` or `env_inherit`.
- **Avoid redundant wrappers**: Do not add a custom rule or macro for a single
  call site. Reuse existing macros, `config_setting`s, and platforms instead of
  declaring duplicates.

## Hermeticity, cache correctness, and RBE

- **Hermetic and RBE-first**: Default to hermetic, reproducible actions and
  remote Linux execution. Locally, `--config=ci` applies only the CI test tag
  filters; remote execution and remote caching are supplied by
  `tools/ci/bazel.sh` (`--config=bb-workflow` with `BB_RO_KEY` / `BB_RW_KEY`).
- **No host leakage**: Never depend on host tools (`PATH`, `/usr/...`, `/opt/...`,
  `$HOME`), `use_default_shell_env = True`, `env_inherit`, or unset
  `--action_env` flags that inherit client environment state. Never write
  outside declared outputs or into the source tree or host caches (`CARGO_HOME`,
  `GOCACHE`, etc.).
- **Deterministic, cache-friendly actions**: Avoid embedded timestamps,
  hostnames, absolute paths, unordered iteration, volatile inputs (`.git/`,
  over-broad `glob(["**"])`), or `--stamp` on non-release targets. Avoid
  unnecessary configuration transitions (`transition`, `cfg`, `--platforms`
  splits) that duplicate the target graph.
- **Never mask hermeticity bugs with escape tags**: Do not add `local`,
  `no-sandbox`, `no-remote`, `no-remote-exec`, `no-cache`, or `requires-network`
  to work around a fixable sandbox or dependency issue. Opt out only when
  strictly unavoidable (such as live external advisory feeds or host Docker,
  KVM, or btrfs privileges), explain the limitation in a comment, and isolate
  those targets with semantic tags (for example `external` or `privileged`) and
  `--test_tag_filters`.
- **No `manual` tags on public targets**: Never tag public targets `manual`.
  `bazel build //...` must validate every public target in the repository.
  Private helper targets created by macros that a public test depends on (for
  example, raw test helpers wrapped by a public test target) should remain
  `manual` so wildcard `bazel test //...` does not invoke them directly.

## Cross-compilation and multi-platform support

- **Maximize cross-compilation**: Avoid single-OS or single-CPU
  `target_compatible_with` locks whenever multi-platform tool archives or
  cross-toolchains are available.
- **Platform selection**: Pin archives for all published target platforms in
  `MODULE.bazel` and wire them through `config_setting` + `select()` aliases
  (`@platforms//os:*`, `@platforms//cpu:*`). Cross-compile binaries on RBE for
  downstream integration and system tests.

## CI workflows and remote cache

- **Independent workflows**: Split independent Bazel CI lanes into separate
  top-level workflows under `.github/workflows/` rather than chaining unrelated
  jobs into one workflow.
- **Ungated PR cache**: Keep PR and fork workflows ungated with read-only
  remote cache access (`BB_RO_KEY`, `BB_READ_ONLY: "1"`) so external
  contributors get cache hits. Reserve `BB_RW_KEY` for `main` pushes only.

## Gazelle, Buildifier, and upgrades

- Keep all `MODULE.bazel`, `BUILD.bazel`, and `.bzl` files clean under
  `buildifier -mode=check -lint=warn`.
- Let Gazelle own generated `BUILD.bazel` files
  (`bazel run //bazel/gazelle:gazelle -- -mode=diff`). Avoid `# keep` or broad
  `# gazelle:ignore` directives without a documented reason, and keep targets
  alongside their sources.
- Local git hooks are configured in `lefthook.yaml` (enable with
  `lefthook install`) and verified in CI by `Bazel shadow lint`
  (`lefthook validate` and
  `lefthook run pre-commit --all-files --command buildifier --command shell-syntax`).
- When upgrading Bazel, rulesets, or BCR modules, drop patches fixed upstream
  and verify any remaining patches still apply cleanly.
