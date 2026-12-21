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

PROTOC="$(rlocation "${FUZZ_PROTOC:?}")"
[[ -x "$PROTOC" ]] || { echo "Missing protoc runfile" >&2; exit 1; }
export PROTOC

work_dir="${TEST_TMPDIR}/workspace"
# A manifest entry can point straight into a checkout. Only stage the
# declared files, retaining Cargo's relative path dependencies.
read -r -a inputs <<< "${FUZZ_INPUTS:?}"
for key in "${inputs[@]}"; do
  src="$(rlocation "${key}")"
  dest="${work_dir}/${key#*/}"
  mkdir -p "${dest%/*}"
  cp -L "${src}" "${dest}"
done
chmod u+w "${work_dir}/fuzz/Cargo.lock"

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

rustup_bin="${1:-rustup}"
"${rustup_bin}" show active-toolchain
cargo_bin="$("${rustup_bin}" which cargo)"
export PATH="${cargo_bin%/*}:${PATH}"
cargo install cargo-fuzz --locked --version "$(cat cargo-fuzz.version)" --root "${fuzz_tools}"
export PATH="${fuzz_tools}/bin:${PATH}"

cargo fetch --locked
cp Cargo.lock "${TEST_TMPDIR}/fuzz-Cargo.lock"
mkdir -p corpus/slot_dhcp
cargo fuzz run slot_dhcp corpus/slot_dhcp seeds/slot_dhcp -- \
  -max_total_time=30 -timeout=5 -rss_limit_mb=2048
cmp Cargo.lock "${TEST_TMPDIR}/fuzz-Cargo.lock"
