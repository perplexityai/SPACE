"""with_cfg transitions for cross-compiling Windows x86_64 MSVC guest targets."""

load("@rules_rust//rust:defs.bzl", "rust_clippy")
load("@with_cfg.bzl", "with_cfg")

# Keep pipelined_compilation disabled inside the Windows MSVC transition:
# rules_rust pipelined compilation (.rmeta) fails crate resolution (E0463) on
# Windows MSVC rust_test/rust_clippy targets under experimental_use_cc_common_link,
# while Linux/host builds benefit from pipelined_compilation=True globally.
def _configure_windows_guest(builder):
    return (
        builder.set(
            "platforms",
            [Label("//platforms:windows_x86_64")],
        )
            .set(
            Label("@rules_rust//rust/settings:experimental_use_cc_common_link"),
            True,
        )
            .set(
            Label("@rules_rust//rust/settings:pipelined_compilation"),
            False,
        )
            .extend(
            "action_env",
            ["CARGO_FEATURE_PREFER_INTRINSICS=1"],
        )
            .extend(
            "linkopt",
            [
                "ntdll.lib",
                "synchronization.lib",
                "dbghelp.lib",
            ],
        )
            .build()
    )

# Cross-compile Windows x86_64 MSVC guest targets from Linux using the hermetic
# LLVM MSVC toolchain. CARGO_FEATURE_PREFER_INTRINSICS=1 tells blake3's build
# script to use intrinsics instead of invoking Windows-only ml64.exe.
windows_guest_filegroup, _windows_guest_filegroup_internal = _configure_windows_guest(
    with_cfg(native.filegroup),
)

windows_guest_genrule, _windows_guest_genrule_internal = _configure_windows_guest(
    with_cfg(native.genrule),
)

windows_guest_clippy, _windows_guest_clippy_internal = _configure_windows_guest(
    with_cfg(rust_clippy),
)
