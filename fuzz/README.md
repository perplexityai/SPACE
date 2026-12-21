# Fuzz targets

This standalone Cargo workspace exercises production libraries through thin
`cargo-fuzz` targets. It has its own lockfile and date-pinned nightly toolchain;
the main workspace keeps its stable compiler and normal build profiles.

## Run locally

Install a C++ compiler and `protoc`, then run from the repository root:

```sh
cd fuzz
cargo install cargo-fuzz --locked --version "$(cat cargo-fuzz.version)"
cargo fmt -- --check
cargo fetch --locked
mkdir -p corpus/slot_dhcp
cargo fuzz run slot_dhcp corpus/slot_dhcp seeds/slot_dhcp -- -max_total_time=60 -timeout=5 -rss_limit_mb=2048
```

The first invocation installs the nightly specified in `rust-toolchain.toml`
through rustup if needed. Fuzzing is supported on Linux and macOS. Change
`-max_total_time` for a longer local investigation.

`slot_dhcp` exercises the bounded guest-link DHCP codec in `net/common`.
The two checked-in seeds are synthetic DHCP DISCOVER and REQUEST packets,
using the same fictional MAC and fixed guest address as the parser tests.
They let mutations reach option parsing instead of only rejecting headers.
The mutable corpus, crash artifacts, coverage and instrumented build output
are ignored. `Cargo.lock` and the small, curated seed set are committed.

## CI and maintenance

Formatting (`//fuzz:fuzz_rustfmt_test`) and Clippy run in
`.github/workflows/bazel-rust-static-ci.yml`. Seed replay
(`//fuzz:slot_dhcp_seeds_test`) runs in `.github/workflows/bazel-ci.yml`.
The 30-second AddressSanitizer fuzz run and `fuzz/Cargo.lock` verification
(`//fuzz:slot_dhcp_fuzz_test`) run in `.github/workflows/bazel-host-tests-ci.yml`
on pull requests when `bazel-diff-gate` reports the target affected or cannot
determine impact. This includes changes to its declared harness, seeds, crate
sources and proto inputs, not every file under `fuzz/`. Explicit dispatch of
the host-tests workflow also runs the check; main pushes and merge-queue
runs do not. The workflow uploads failing inputs if the fuzz step fails.

The runner provides `rustup` and a native C++ toolchain (CI ensures Clang is
installed). The sanitizer build needs nightly Rust and a C++ compiler for
libFuzzer, separate from the main workspace's stable Rust build. In the test
scratch directory, rustup installs the nightly pinned in `rust-toolchain.toml`
and its Cargo installs the `cargo-fuzz` version in `cargo-fuzz.version`.
Bazel supplies `protoc` from `//bazel/core:protoc` and stages the declared
sources, lockfile and seeds. Because setup uses the network and each timed
run exercises new inputs, this is a runner-local, uncached `functional_test`.

Manual local runs remain available using the commands above. This is a short
regression budget, not exhaustive fuzz qualification.

Add targets as `[[bin]]` entries in `Cargo.toml`, with a thin wrapper under
`fuzz_targets/` and at least one synthetic seed under `seeds/<target>/`.
Keep production parsing and validation in the owning library. Split harness
crates only when dependencies or incompatible features justify it.

Minimize any discovered failure with `cargo fuzz tmin`, then add a deterministic
regression test in the owning library. Review inputs for sensitive information
before committing them; never add captured tenant traffic or credentials.
Update the nightly pin, `cargo-fuzz.version` and lockfile deliberately and rerun
all targets. Build artifacts remain local to this workspace.
