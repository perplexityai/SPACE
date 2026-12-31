#!/usr/bin/env bash
# Runs the advisory lint over the workspace. Exits non-zero on a finding.
#
# Needs the protobuf well-known type includes (Debian: libprotobuf-dev), and on
# PATH: protoc, curl, and
#   cargo install --locked cargo-dylint@6.8.0 dylint-link@6.8.0
# and, from this directory, `rustup toolchain install` for the pinned nightly.
set -euo pipefail

lint="$(cd "$(dirname "$0")" && pwd)"
cd "$lint/../.."
export CARGO_TARGET_DIR="${DYLINT_TARGET_DIR:-$PWD/target/dylint}"
trap 'echo "dropped_must_finish lint ran for ${SECONDS}s"' EXIT

# Dylint builds its driver against clippy_utils and by default clones
# rust-clippy from GitHub to find it. Use the release on crates.io, checked by
# digest. It must match the nightly in rust-toolchain.toml.
clippy_utils=0.1.101
clippy_utils_sha256=6c19478470dc8df8d168e83048d2116a6f0a532c23827560534ae40bfd39cd46
if [ -z "${DYLINT_CLIPPY_REPO:-}" ]; then
    DYLINT_CLIPPY_REPO="$CARGO_TARGET_DIR/clippy"
    crate="$DYLINT_CLIPPY_REPO/clippy_utils.crate"
    mkdir -p "$DYLINT_CLIPPY_REPO/clippy_utils"
    curl --fail --silent --show-error --location --retry 3 --output "$crate" \
        "https://static.crates.io/crates/clippy_utils/clippy_utils-$clippy_utils.crate"
    echo "$clippy_utils_sha256  $crate" | sha256sum --check --quiet
    tar -xzf "$crate" -C "$DYLINT_CLIPPY_REPO/clippy_utils" --strip-components=1
fi
export DYLINT_CLIPPY_REPO DYLINT_CLIPPY_REPO_PINNED=1

# Deny only this lint: the nightly's other warnings are not this check's.
export DYLINT_RUSTFLAGS="-D dropped_must_finish"
cargo dylint --path "$lint" -- --locked --keep-going --workspace --all-targets
