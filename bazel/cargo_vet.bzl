"""Bazel macros for cargo-deny and cargo-vet dependency vetting tests."""

load("@rules_shell//shell:sh_test.bzl", "sh_test")

_DEFAULT_CARGO = "@rules_rust//rust/toolchain:current_cargo_files"
_DEFAULT_RUSTC = "@rules_rust//rust/toolchain:current_rustc_files"
_DEFAULT_MANIFEST = "//:Cargo.toml"

def _cargo_vetting_test(
        *,
        name,
        mode,
        tool,
        data,
        supply_chain = [],
        cargo = _DEFAULT_CARGO,
        rustc = _DEFAULT_RUSTC,
        manifest = _DEFAULT_MANIFEST,
        **kwargs):
    args = [
        "--mode",
        mode,
        "--tool",
        "$(rlocationpath %s)" % tool,
        "--cargo",
        "$(rlocationpath %s)" % cargo,
        "--rustc",
        "$(rlocationpath %s)" % rustc,
        "--manifest",
        "$(rlocationpath %s)" % manifest,
    ]
    if supply_chain:
        args.append("--")
        args.extend(["$(rlocationpaths %s)" % label for label in supply_chain])

    sh_test(
        name = name,
        srcs = ["//bazel:cargo_vet_runner.sh"],
        args = args,
        data = [
            tool,
            cargo,
            rustc,
            manifest,
        ] + list(data) + list(supply_chain),
        deps = ["@rules_shell//shell/runfiles"],
        **kwargs
    )

def cargo_deny_test(
        name,
        tool,
        data,
        cargo = _DEFAULT_CARGO,
        rustc = _DEFAULT_RUSTC,
        manifest = _DEFAULT_MANIFEST,
        **kwargs):
    """Runs `cargo-deny --locked --all-features check advisories licenses sources` using Bazel's Rust toolchain."""
    _cargo_vetting_test(
        name = name,
        mode = "deny",
        tool = tool,
        data = data,
        cargo = cargo,
        rustc = rustc,
        manifest = manifest,
        **kwargs
    )

def cargo_vet_test(
        name,
        tool,
        data,
        supply_chain,
        cargo = _DEFAULT_CARGO,
        rustc = _DEFAULT_RUSTC,
        manifest = _DEFAULT_MANIFEST,
        **kwargs):
    """Runs `cargo-vet vet --locked` against the checked-in supply-chain store using Bazel's Rust toolchain."""
    _cargo_vetting_test(
        name = name,
        mode = "vet",
        tool = tool,
        data = data,
        supply_chain = supply_chain,
        cargo = cargo,
        rustc = rustc,
        manifest = manifest,
        **kwargs
    )
