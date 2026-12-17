#!/usr/bin/env bash
# Compute, stamp, read, and verify the host runner fingerprint used as
# SPACE_RUNNER_FINGERPRINT in Bazel `no-remote-exec` host test cache keys.
#
# Subcommands:
#   manifest                          Print canonical host runtime version lines.
#   compute [--verbose]               Print SHA-256 hex digest of `manifest`.
#   stamp [--output PATH]             Write digest (+ .manifest) to PATH
#                                     (default: /etc/space-runner-fingerprint).
#   read [--file PATH]                Read stamped digest from PATH if present,
#                                     otherwise fall back to `compute`.
#   verify [--file PATH] [--pin PATH] Verify `read` against PIN file
#                                     (default: bazel/systemtest/kind_host_salt.txt).
#                                     Enforces exact match when PIN is a 64-char
#                                     SHA-256 hex digest; accepts legacy integer
#                                     salts while still printing the live digest.
set -euo pipefail

DEFAULT_FINGERPRINT_FILE="/etc/space-runner-fingerprint"
DEFAULT_PIN_FILE="bazel/systemtest/kind_host_salt.txt"
OS_RELEASE_FILE="${SPACE_RUNNER_OS_RELEASE_FILE:-/etc/os-release}"

normalize_line() {
  # Collapse runs of whitespace and strip leading/trailing spaces.
  tr '\r\t' '  ' | sed -e 's/  */ /g' -e 's/^ //' -e 's/ $//'
}

first_line_or_absent() {
  local bin="$1"
  shift
  if ! command -v "${bin}" >/dev/null 2>&1; then
    printf 'absent\n'
    return 0
  fi
  local out
  if ! out="$("${bin}" "$@" 2>&1)"; then
    if [[ -z "${out}" ]]; then
      printf 'error\n'
      return 0
    fi
  fi
  local line
  line="$(printf '%s\n' "${out}" | head -n 1 | normalize_line)"
  if [[ -z "${line}" ]]; then
    printf 'unknown\n'
  else
    printf '%s\n' "${line}"
  fi
}

read_os_release_field() {
  local key="$1"
  if [[ ! -r "${OS_RELEASE_FILE}" ]]; then
    printf 'unknown\n'
    return 0
  fi
  local raw
  raw="$(awk -F= -v k="${key}" '$1 == k { sub(/^[^=]*=/, ""); print; exit }' "${OS_RELEASE_FILE}" | tr -d '"'\''' | normalize_line)"
  if [[ -z "${raw}" ]]; then
    printf 'unknown\n'
  else
    printf '%s\n' "${raw}"
  fi
}

kubectl_version() {
  if ! command -v kubectl >/dev/null 2>&1; then
    printf 'absent\n'
    return 0
  fi
  local out git_ver
  out="$(kubectl version --client --output=yaml 2>/dev/null || kubectl version --client 2>&1 || true)"
  git_ver="$(printf '%s\n' "${out}" | awk '/gitVersion:/ { print $2; exit }' | normalize_line)"
  if [[ -n "${git_ver}" ]]; then
    printf '%s\n' "${git_ver}"
    return 0
  fi
  local line
  line="$(printf '%s\n' "${out}" | head -n 1 | normalize_line)"
  printf '%s\n' "${line:-unknown}"
}

docker_version() {
  if command -v dockerd >/dev/null 2>&1; then
    first_line_or_absent dockerd --version
  elif command -v docker >/dev/null 2>&1; then
    first_line_or_absent docker --version
  else
    printf 'absent\n'
  fi
}

emit_manifest() {
  printf 'btrfs=%s\n' "$(first_line_or_absent btrfs --version)"
  printf 'containerd=%s\n' "$(first_line_or_absent containerd --version)"
  printf 'dockerd=%s\n' "$(docker_version)"
  printf 'go=%s\n' "$(first_line_or_absent go version)"
  printf 'grpcurl=%s\n' "$(first_line_or_absent grpcurl --version)"
  printf 'helm=%s\n' "$(first_line_or_absent helm version --short)"
  printf 'kernel_arch=%s\n' "$(uname -m | normalize_line)"
  printf 'kernel_release=%s\n' "$(uname -r | normalize_line)"
  printf 'kind=%s\n' "$(first_line_or_absent kind version)"
  printf 'kubectl=%s\n' "$(kubectl_version)"
  printf 'nft=%s\n' "$(first_line_or_absent nft --version)"
  printf 'os_id=%s\n' "$(read_os_release_field ID)"
  printf 'os_version_id=%s\n' "$(read_os_release_field VERSION_ID)"
  printf 'tilt=%s\n' "$(first_line_or_absent tilt version)"
  printf 'uv=%s\n' "$(first_line_or_absent uv --version)"
}

sha256_stdin() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum | awk '{ print $1 }'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 | awk '{ print $1 }'
  else
    echo "error: neither sha256sum nor shasum found on PATH" >&2
    return 1
  fi
}

is_sha256_hex() {
  [[ "$1" =~ ^[0-9a-f]{64}$ ]]
}

read_first_value_line() {
  local path="$1"
  awk '
    /^[[:space:]]*#/ { next }
    /^[[:space:]]*$/ { next }
    {
      gsub(/^[[:space:]]+|[[:space:]]+$/, "")
      print
      exit
    }
  ' "${path}"
}

cmd_manifest() {
  emit_manifest
}

cmd_compute() {
  local verbose=0
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --verbose) verbose=1; shift ;;
      *) echo "unknown option for compute: $1" >&2; exit 2 ;;
    esac
  done
  local manifest
  manifest="$(emit_manifest)"
  if (( verbose )); then
    printf '%s\n' "${manifest}" >&2
  fi
  printf '%s\n' "${manifest}" | sha256_stdin
}

cmd_stamp() {
  local output="${DEFAULT_FINGERPRINT_FILE}"
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --output) output="$2"; shift 2 ;;
      *) echo "unknown option for stamp: $1" >&2; exit 2 ;;
    esac
  done
  local manifest digest tmp_digest tmp_manifest out_dir
  manifest="$(emit_manifest)"
  digest="$(printf '%s\n' "${manifest}" | sha256_stdin)"
  out_dir="$(dirname "${output}")"
  mkdir -p "${out_dir}"
  tmp_digest="${output}.tmp.$$"
  tmp_manifest="${output}.manifest.tmp.$$"
  printf '%s\n' "${digest}" >"${tmp_digest}"
  printf '%s\n' "${manifest}" >"${tmp_manifest}"
  chmod 0644 "${tmp_digest}" "${tmp_manifest}"
  mv -f "${tmp_digest}" "${output}"
  mv -f "${tmp_manifest}" "${output}.manifest"
  printf '%s\n' "${digest}"
}

cmd_read() {
  local fp_file="${DEFAULT_FINGERPRINT_FILE}"
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --file) fp_file="$2"; shift 2 ;;
      *) echo "unknown option for read: $1" >&2; exit 2 ;;
    esac
  done
  if [[ -r "${fp_file}" ]]; then
    local stamped
    stamped="$(read_first_value_line "${fp_file}")"
    if is_sha256_hex "${stamped}"; then
      printf '%s\n' "${stamped}"
      return 0
    fi
    echo "warning: ${fp_file} does not contain a valid 64-char SHA-256; recomputing" >&2
  fi
  cmd_compute
}

cmd_verify() {
  local fp_file="${DEFAULT_FINGERPRINT_FILE}"
  local pin_file="${DEFAULT_PIN_FILE}"
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --file) fp_file="$2"; shift 2 ;;
      --pin) pin_file="$2"; shift 2 ;;
      *) echo "unknown option for verify: $1" >&2; exit 2 ;;
    esac
  done
  if [[ ! -r "${pin_file}" ]]; then
    echo "error: runner fingerprint pin file not readable: ${pin_file}" >&2
    exit 1
  fi
  local expected actual
  expected="$(read_first_value_line "${pin_file}")"
  actual="$(cmd_read --file "${fp_file}")"
  if [[ -z "${expected}" ]]; then
    echo "error: runner fingerprint pin file is empty: ${pin_file}" >&2
    exit 1
  fi
  if is_sha256_hex "${expected}"; then
    if [[ "${actual}" != "${expected}" ]]; then
      echo "error: runner fingerprint mismatch against ${pin_file}" >&2
      echo "  expected: ${expected}" >&2
      echo "  actual:   ${actual}" >&2
      echo "  update ${pin_file} in a PR when rolling to a new custom runner snapshot." >&2
      if [[ -r "${fp_file}.manifest" ]]; then
        echo "  runner manifest (${fp_file}.manifest):" >&2
        sed 's/^/    /' "${fp_file}.manifest" >&2
      fi
      exit 1
    fi
    echo "runner fingerprint verified against ${pin_file}: ${actual}" >&2
  elif [[ "${expected}" =~ ^[0-9]+$ ]]; then
    echo "info: ${pin_file} holds legacy manual salt (${expected}); using live runner fingerprint ${actual}" >&2
  else
    echo "error: malformed runner fingerprint pin in ${pin_file}: ${expected}" >&2
    echo "  expected a 64-character lowercase SHA-256 hex digest or a legacy integer salt." >&2
    exit 1
  fi
  printf '%s\n' "${actual}"
}

subcmd="${1:-}"
if [[ -z "${subcmd}" ]]; then
  echo "usage: $0 <manifest|compute|stamp|read|verify> [args...]" >&2
  exit 2
fi
shift

case "${subcmd}" in
  manifest) cmd_manifest "$@" ;;
  compute) cmd_compute "$@" ;;
  stamp) cmd_stamp "$@" ;;
  read) cmd_read "$@" ;;
  verify) cmd_verify "$@" ;;
  *) echo "unknown subcommand: ${subcmd}" >&2; exit 2 ;;
esac
