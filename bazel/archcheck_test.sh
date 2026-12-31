#!/usr/bin/env bash
# --- begin runfiles.bash initialization v3 ---
set -uo pipefail; set +e; f=bazel_tools/tools/bash/runfiles/runfiles.bash
# shellcheck disable=SC1090
source "${RUNFILES_DIR:-/dev/null}/$f" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "${RUNFILES_MANIFEST_FILE:-/dev/null}" | cut -f2- -d' ')" 2>/dev/null || \
  source "$0.runfiles/$f" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "$0.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "$0.exe.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \
  true
f=; set -e
# --- end runfiles.bash initialization v3 ---

resolve_runfile() {
  local path="$1"
  local resolved=""
  if declare -F rlocation >/dev/null 2>&1; then
    resolved="$(rlocation "${path}" || true)"
  fi
  if [[ -n "${resolved}" && -e "${resolved}" ]]; then
    realpath "${resolved}"
    return 0
  fi
  if [[ -e "${path}" ]]; then
    realpath "${path}"
    return 0
  fi
  echo "archcheck_test.sh: failed to resolve runfile: ${path}" >&2
  exit 1
}

archcheck_bin="$(resolve_runfile "${ARCHCHECK_RLOCATION:?}")"
cargo_bin="$(resolve_runfile "${CARGO_RLOCATION:?}")"
rustc_bin="$(resolve_runfile "${RUSTC_RLOCATION:?}")"
repo_prefix="${CARGO_TOML_RLOCATION:?}"
repo_prefix="${repo_prefix%/Cargo.toml}"
# What the external_sources rule reads, listed by
# //bazel:bazel_files_repo.bzl. The rule is skipped without MODULE.bazel.
inputs_manifest="${EXTERNAL_SOURCE_INPUTS_RLOCATION:?}"
inputs_prefix="${inputs_manifest%/manifest.txt}/files"

ws="${TEST_TMPDIR:?}/workspace"
rm -rf "${ws}"
mkdir -p "${ws}" "${TEST_TMPDIR}/cargo-home"

# archcheck intentionally skips symlinks below `crates/.../src/`, whereas
# Bazel materializes runfiles as symlinks. Dereference the declared workspace
# entries into TEST_TMPDIR so archcheck sees a regular directory tree.
entries=(
  ARCHITECTURE.toml
  Cargo.lock
  Cargo.toml
  architecture-baseline.toml
  crates
  db
  early-return-reasons.toml
  external-sources.txt
)

if [[ -n "${RUNFILES_DIR:-}" && -f "${RUNFILES_DIR}/${repo_prefix}/Cargo.toml" ]]; then
  for item in "${entries[@]}"; do
    cp -RL "${RUNFILES_DIR}/${repo_prefix}/${item}" "${ws}/${item}"
  done
  while IFS= read -r rel; do
    if [[ "${rel}" == */* ]]; then
      mkdir -p "${ws}/${rel%/*}"
    fi
    cp -Lf "${RUNFILES_DIR}/${inputs_prefix}/${rel}" "${ws}/${rel}"
  done <"${RUNFILES_DIR}/${inputs_manifest}"
elif [[ -n "${RUNFILES_MANIFEST_FILE:-}" && -f "${RUNFILES_MANIFEST_FILE}" ]]; then
  declare -A seen_dirs=()
  while IFS=' ' read -r key target; do
    if [[ "${key}" == "${inputs_prefix}/"* ]]; then
      rel="${key#"${inputs_prefix}"/}"
    elif [[ "${key}" == "${repo_prefix}/"* ]]; then
      rel="${key#"${repo_prefix}"/}"
      case "${rel}" in
        ARCHITECTURE.toml | Cargo.lock | Cargo.toml | architecture-baseline.toml | crates/* | db/*) ;;
        early-return-reasons.toml | external-sources.txt) ;;
        *) continue ;;
      esac
    else
      continue
    fi
    dir="${rel%/*}"
    if [[ "${dir}" != "${rel}" && -z "${seen_dirs[${dir}]+x}" ]]; then
      mkdir -p "${ws}/${dir}"
      seen_dirs["${dir}"]=1
    fi
    cp -Lf "${target}" "${ws}/${rel}"
  done < "${RUNFILES_MANIFEST_FILE}"
else
  echo "archcheck_test.sh: neither RUNFILES_DIR nor RUNFILES_MANIFEST_FILE is available" >&2
  exit 1
fi

cargo_dir="$(dirname "${cargo_bin}")"
rustc_dir="$(dirname "${rustc_bin}")"
export CARGO="${cargo_bin}"
export RUSTC="${rustc_bin}"
export CARGO_HOME="${TEST_TMPDIR}/cargo-home"
export PATH="${cargo_dir}:${rustc_dir}:${PATH}"

if [[ "${1:-}" == --repository-test ]]; then
  shift
  # repository.rs resolves its compile-time CARGO_MANIFEST_DIR from the cwd.
  cd "${ws}"
  exec "${archcheck_bin}" "$@"
fi
exec "${archcheck_bin}" --root "${ws}"
