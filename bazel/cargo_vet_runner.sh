#!/usr/bin/env bash
# --- begin runfiles.bash initialization v3 ---
set -uo pipefail; set +e; f=bazel_tools/tools/bash/runfiles/runfiles.bash
# shellcheck disable=SC1090
source "${RUNFILES_DIR:-/dev/null}/$f" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "${RUNFILES_MANIFEST_FILE:-/dev/null}" | cut -f2- -d' ')" 2>/dev/null || \
  source "$0.runfiles/$f" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "$0.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "$0.exe.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \
  { echo>&2 "ERROR: cannot find $f"; exit 1; }; f=; set -e
# --- end runfiles.bash initialization v3 ---

resolve_runfile() {
  local path="$1"
  local resolved
  resolved="$(rlocation "${path}")"
  if [[ -z "${resolved}" || ! -e "${resolved}" ]]; then
    echo "cargo_vet_runner.sh: failed to resolve runfile: ${path}" >&2
    exit 1
  fi
  printf '%s\n' "${resolved}"
}

mode=""
tool_rloc=""
cargo_rloc=""
rustc_rloc=""
manifest_rloc=""
supply_chain_rlocs=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode)
      mode="$2"
      shift 2
      ;;
    --tool)
      tool_rloc="$2"
      shift 2
      ;;
    --cargo)
      cargo_rloc="$2"
      shift 2
      ;;
    --rustc)
      rustc_rloc="$2"
      shift 2
      ;;
    --manifest)
      manifest_rloc="$2"
      shift 2
      ;;
    --)
      shift
      supply_chain_rlocs=("$@")
      break
      ;;
    *)
      echo "cargo_vet_runner.sh: unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

if [[ -z "${mode}" || -z "${tool_rloc}" || -z "${cargo_rloc}" || -z "${rustc_rloc}" || -z "${manifest_rloc}" ]]; then
  echo "usage: cargo_vet_runner.sh --mode deny|vet --tool PATH --cargo PATH --rustc PATH --manifest PATH [-- SUPPLY_CHAIN_FILES...]" >&2
  exit 2
fi

tool="$(resolve_runfile "${tool_rloc}")"
cargo_bin="$(resolve_runfile "${cargo_rloc}")"
rustc_bin="$(resolve_runfile "${rustc_rloc}")"
manifest_path="$(resolve_runfile "${manifest_rloc}")"
workspace_dir="$(cd "$(dirname "${manifest_path}")" && pwd -P)"

tmp_root="${TEST_TMPDIR:-$(mktemp -d)}"
export HOME="${tmp_root}/home"
export CARGO_HOME="${tmp_root}/cargo-home"
export CARGO_TARGET_DIR="${tmp_root}/target"
export CARGO="${cargo_bin}"
export RUSTC="${rustc_bin}"
PATH="$(dirname "${tool}"):$(dirname "${cargo_bin}"):$(dirname "${rustc_bin}"):${PATH}"
export PATH

mkdir -p "${HOME}" "${CARGO_HOME}" "${CARGO_TARGET_DIR}"
cd "${workspace_dir}"

case "${mode}" in
  deny)
    exec "${tool}" --locked --all-features check advisories licenses sources
    ;;
  vet)
    if [[ ${#supply_chain_rlocs[@]} -eq 0 ]]; then
      echo "cargo_vet_runner.sh: --mode vet requires supply-chain files after --" >&2
      exit 2
    fi
    store_dir="${tmp_root}/supply-chain"
    mkdir -p "${store_dir}"
    for supply_rloc in "${supply_chain_rlocs[@]}"; do
      supply_src="$(resolve_runfile "${supply_rloc}")"
      cp -L "${supply_src}" "${store_dir}/$(basename "${supply_src}")"
    done
    chmod u+w "${store_dir}"/*
    exec "${tool}" vet --locked --store-path "${store_dir}" --cache-dir "${tmp_root}/cargo-vet-cache"
    ;;
  *)
    echo "cargo_vet_runner.sh: unsupported --mode: ${mode}" >&2
    exit 2
    ;;
esac
