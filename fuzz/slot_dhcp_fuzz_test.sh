#!/usr/bin/env bash
set -euo pipefail

# --- begin runfiles.bash initialization v3 ---
# Copy-pasted from the Bazel Bash runfiles library v3.
set -uo pipefail
set +e
f=bazel_tools/tools/bash/runfiles/runfiles.bash
# shellcheck disable=SC1090
source "${RUNFILES_DIR:-/dev/null}/$f" 2>/dev/null \
  || source "$(grep -sm1 "^$f " "${RUNFILES_MANIFEST_FILE:-/dev/null}" | cut -f2- -d' ')" 2>/dev/null \
  || source "$0.runfiles/$f" 2>/dev/null \
  || source "$(grep -sm1 "^$f " "$0.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null \
  || source "$(grep -sm1 "^$f " "$0.exe.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null \
  || {
    echo >&2 "ERROR: cannot find $f"
    exit 1
  }
f=
set -e
# --- end runfiles.bash initialization v3 ---

cargo_toml="$(rlocation _main/Cargo.toml)"
if [[ -z "${cargo_toml}" || ! -f "${cargo_toml}" ]]; then
  echo >&2 "ERROR: failed to locate workspace Cargo.toml in runfiles"
  exit 1
fi

src_root="$(dirname "${cargo_toml}")"
work_dir="${TEST_TMPDIR}/workspace"
mkdir -p "${work_dir}"
cp -RL "${src_root}/." "${work_dir}/"
chmod -R u+w "${work_dir}"

export HOME="${TEST_TMPDIR}/home"
export RUSTUP_HOME="${TEST_TMPDIR}/rustup-home"
export CARGO_HOME="${TEST_TMPDIR}/cargo-home"
fuzz_tools="${TEST_TMPDIR}/fuzz-tools"
mkdir -p "${HOME}" "${RUSTUP_HOME}" "${CARGO_HOME}" "${fuzz_tools}"

save_artifacts() {
  local artifacts_dir="${work_dir}/fuzz/artifacts"
  if [[ -d "${artifacts_dir}" && -n "${TEST_UNDECLARED_OUTPUTS_DIR:-}" ]]; then
    mkdir -p "${TEST_UNDECLARED_OUTPUTS_DIR}/artifacts"
    cp -R "${artifacts_dir}/." "${TEST_UNDECLARED_OUTPUTS_DIR}/artifacts/"
  fi
}
trap save_artifacts EXIT

cd "${work_dir}/fuzz"

rustup show active-toolchain
cargo install cargo-fuzz --locked --version "$(cat cargo-fuzz.version)" --root "${fuzz_tools}"
export PATH="${fuzz_tools}/bin:${PATH}"

cargo fetch --locked
cp Cargo.lock "${TEST_TMPDIR}/fuzz-Cargo.lock"
mkdir -p corpus/slot_dhcp
cargo fuzz run slot_dhcp corpus/slot_dhcp seeds/slot_dhcp -- \
  -max_total_time=30 -timeout=5 -rss_limit_mb=2048
cmp Cargo.lock "${TEST_TMPDIR}/fuzz-Cargo.lock"
