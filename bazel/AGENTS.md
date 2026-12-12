# Bazel — Agent Instructions

This file defines repository-wide contracts for Bazel rules, `BUILD.bazel` files,
`MODULE.bazel`, and Bazel CI workflows under SPACE.

## Rules and Starlark

- **Consult the Bazel ecosystem first**: Before writing custom Starlark rules
  or glue scripts, check the Bazel Central Registry (BCR) and upstream rulesets
  (`rules_rust`, `rules_rs`, `rules_shell`, `rules_python`, `rules_oci`,
  `rules_itest`, `rules_systemtest`, `aspect_rules_lint`, etc.) for an
  idiomatic existing rule.
- **Bazel-native over huge bash scripts**: Prefer native rules (`sh_test`,
  `sh_binary`, `py_test`, `rust_test`, `rules_oci`, `rules_itest`,
  `rules_systemtest`, etc.) over large wrapper scripts or ad-hoc custom rules.
  Do not write huge bash scripts; keep shell glue minimal and idiomatic.
- **No inline bash in Starlark**: Never synthesize shell scripts inside `.bzl`
  files via `ctx.actions.write`. Put executable logic in separate checked-in
  `.sh` scripts (passing `shellcheck`) and wire them through `sh_test` /
  `sh_binary` with `args` or `env`.
- **Standard runfiles resolution**: Always resolve runtime paths with
  `@rules_shell//shell/runfiles` (the standard `runfiles.bash` v3 boilerplate,
  `rlocation`, and `$(rlocationpath ...)` / `$(rlocationpaths ...)`) rather
  than hand-rolled `realpath` or `short_path` lookups, so targets work under
  `--nobuild_runfile_links` and remote execution.

## Hermeticity, RBE, and tags

- **Hermetic and RBE-first**: Default to pinned, sha256-verified dependencies
  and remote Linux execution (`--config=ci`).
- **Minimal opt-outs**: Only add `requires-network`, `local`, or
  `no-remote-exec` when strictly unavoidable (such as live external advisory
  feeds or host Docker, KVM, or btrfs privileges). Isolate non-hermetic or
  privileged tests with semantic tags (for example `external` or `privileged`)
  and `--test_tag_filters`, not `manual`.
- **No `manual` tags**: Never tag targets `manual`. `bazel build //...` must
  validate every target in the repository.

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

## Formatting and Gazelle

- Keep all `MODULE.bazel`, `BUILD.bazel`, and `.bzl` files clean under
  `buildifier -mode=check -lint=warn`.
- Keep generated `BUILD.bazel` files in sync with
  `bazel run //bazel/gazelle:gazelle -- -mode=diff`.
